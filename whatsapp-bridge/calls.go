package main

// Call log: one row per call in store/messages.db, table calls.
//
// Calls reach a linked device in four ways, and all of them are stored:
//   - record:  CallLogRecord, from history sync (callLogRecords) and from app state (call_log mutations). The most complete:
//              direction, result, duration and participants.
//   - message: a CallLogMessage in a chat ("Voice call, 5 min"), or a missed-call stub in history sync.
//   - live:    call stanzas while the bridge runs (offer, accept, reject, terminate). Only calls that ring this account.
//
// A row is never downgraded: a record replaces a message or live row with the same id, never the other way round, except that
// a live row keeps its direction, caller and chat (it saw who rang whom; the synced call log names the account as the creator
// of every call it holds). Rows from messages are keyed by message id, so one call can appear both as a record and as a
// message; readers should treat two such rows with the same chat and nearly the same time as one call.
//
// The synced call log seen so far holds only calls placed from the account: calls to it are known only from live stanzas.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Call is one row of the calls table.
type Call struct {
	ID        string
	ChatJID   string // the other person for a 1:1 call, the group for a group call
	Creator   string // who started it: user part of the JID
	Timestamp time.Time
	IsFromMe  bool
	IsVideo   bool
	IsGroup   bool
	Result    string // connected, missed, rejected, cancelled, unavailable, failed, accepted_elsewhere, ongoing, ...
	Duration  int64  // seconds
	Source    string // record, message or live
}

func createCallsTable(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS calls (
			id TEXT PRIMARY KEY,
			chat_jid TEXT,
			creator TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			is_video BOOLEAN,
			is_group BOOLEAN,
			result TEXT,
			duration INTEGER,
			source TEXT
		);
		CREATE INDEX IF NOT EXISTS calls_chat ON calls (chat_jid, timestamp);
	`)
	return err
}

const callRank = `CASE %s WHEN 'record' THEN 3 WHEN 'message' THEN 2 ELSE 1 END`

// StoreCall inserts a call, or updates it when the new row comes from an equal or better source.
func (store *MessageStore) StoreCall(c Call) error {
	_, err := store.db.Exec(`
		INSERT INTO calls (id, chat_jid, creator, timestamp, is_from_me, is_video, is_group, result, duration, source)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			chat_jid = CASE WHEN calls.source = 'live' THEN calls.chat_jid ELSE excluded.chat_jid END,
			creator = CASE WHEN calls.source = 'live' THEN calls.creator ELSE excluded.creator END,
			is_from_me = CASE WHEN calls.source = 'live' THEN calls.is_from_me ELSE excluded.is_from_me END,
			timestamp = excluded.timestamp, is_video = excluded.is_video, is_group = excluded.is_group,
			result = excluded.result, duration = excluded.duration, source = excluded.source
		WHERE `+fmt.Sprintf(callRank, "excluded.source")+` >= `+fmt.Sprintf(callRank, "calls.source"),
		c.ID, c.ChatJID, c.Creator, c.Timestamp, c.IsFromMe, c.IsVideo, c.IsGroup, c.Result, c.Duration, c.Source)
	return err
}

// phoneJID returns the phone-number JID for a hidden (LID) user when the device store knows it, else the JID itself.
func phoneJID(client *whatsmeow.Client, jid types.JID) types.JID {
	if jid.Server != types.HiddenUserServer {
		return jid.ToNonAD()
	}
	if pn, err := client.Store.LIDs.GetPNForLID(context.Background(), jid.ToNonAD()); err == nil && !pn.IsEmpty() {
		return pn.ToNonAD()
	}
	return jid.ToNonAD()
}

func isMe(client *whatsmeow.Client, jid types.JID) bool {
	if client.Store.ID == nil || jid.IsEmpty() {
		return false
	}
	return jid.User == client.Store.ID.User || jid.User == client.Store.GetLID().User
}

// unixTime reads a timestamp that may be in seconds or milliseconds.
func unixTime(v int64) time.Time {
	if v > 1e12 {
		return time.UnixMilli(v)
	}
	return time.Unix(v, 0)
}

func recordResult(r waSyncAction.CallLogRecord_CallResult) string {
	return strings.ToLower(r.String())
}

// callFromRecord turns a CallLogRecord (history sync or app state) into a row.
func callFromRecord(client *whatsmeow.Client, r *waSyncAction.CallLogRecord) (Call, bool) {
	if r == nil || r.GetCallID() == "" {
		return Call{}, false
	}
	c := Call{
		ID:        r.GetCallID(),
		Timestamp: unixTime(r.GetStartTime()),
		IsFromMe:  !r.GetIsIncoming(),
		IsVideo:   r.GetIsVideo(),
		Result:    recordResult(r.GetCallResult()),
		Duration:  r.GetDuration(),
		Source:    "record",
	}
	if c.Duration > 24*3600 { // milliseconds
		c.Duration /= 1000
	}
	if creator, err := types.ParseJID(r.GetCallCreatorJID()); err == nil {
		c.Creator = phoneJID(client, creator).User
		if !c.IsFromMe {
			c.ChatJID = phoneJID(client, creator).String()
		}
	}
	if g := r.GetGroupJID(); g != "" {
		c.IsGroup = true
		c.ChatJID = g
	}
	if c.ChatJID == "" {
		// An outgoing 1:1 call: the other side is the participant that isn't this account.
		for _, p := range r.GetParticipants() {
			if j, err := types.ParseJID(p.GetUserJID()); err == nil && !isMe(client, j) {
				c.ChatJID = phoneJID(client, j).String()
				break
			}
		}
		if len(r.GetParticipants()) > 2 {
			c.IsGroup = true
		}
	}
	return c, c.ChatJID != ""
}

func messageOutcome(o waProto.CallLogMessage_CallOutcome) string {
	return strings.ToLower(o.String())
}

// callFromMessage reads a CallLogMessage in a chat.
func callFromMessage(client *whatsmeow.Client, id string, chat types.JID, fromMe bool, ts time.Time, msg *waProto.Message) (Call, bool) {
	cl := msg.GetCallLogMesssage()
	if cl == nil || id == "" {
		return Call{}, false
	}
	return Call{
		ID:        "msg:" + id,
		ChatJID:   phoneJID(client, chat).String(),
		Timestamp: ts,
		IsFromMe:  fromMe,
		IsVideo:   cl.GetIsVideo(),
		IsGroup:   chat.Server == types.GroupServer || len(cl.GetParticipants()) > 1,
		Result:    messageOutcome(cl.GetCallOutcome()),
		Duration:  cl.GetDurationSecs(),
		Source:    "message",
	}, true
}

// callFromStub reads a missed-call stub from history sync.
func callFromStub(client *whatsmeow.Client, id string, chat types.JID, ts time.Time, stub waWeb.WebMessageInfo_StubType) (Call, bool) {
	var video, group bool
	switch stub {
	case waWeb.WebMessageInfo_CALL_MISSED_VOICE:
	case waWeb.WebMessageInfo_CALL_MISSED_VIDEO:
		video = true
	case waWeb.WebMessageInfo_CALL_MISSED_GROUP_VOICE:
		group = true
	case waWeb.WebMessageInfo_CALL_MISSED_GROUP_VIDEO:
		video, group = true, true
	default:
		return Call{}, false
	}
	if id == "" {
		return Call{}, false
	}
	return Call{
		ID:        "msg:" + id,
		ChatJID:   phoneJID(client, chat).String(),
		Timestamp: ts,
		IsVideo:   video,
		IsGroup:   group || chat.Server == types.GroupServer,
		Result:    "missed",
		Source:    "message",
	}, true
}

// ---------------------------------------------------------------- live call stanzas

type liveCall struct {
	call     Call
	accepted time.Time
}

// CallTracker follows calls while they ring, so a row can say whether a call was answered and for how long.
type CallTracker struct {
	mu    sync.Mutex
	calls map[string]*liveCall
}

func NewCallTracker() *CallTracker { return &CallTracker{calls: map[string]*liveCall{}} }

func (t *CallTracker) save(store *MessageStore, lc *liveCall, logger waLog.Logger) {
	if err := store.StoreCall(lc.call); err != nil {
		logger.Warnf("Failed to store call: %v", err)
	}
}

func (t *CallTracker) offer(client *whatsmeow.Client, store *MessageStore, meta types.BasicCallMeta, video, group bool, logger waLog.Logger) {
	t.mu.Lock()
	defer t.mu.Unlock()
	creator := meta.CallCreator
	if creator.IsEmpty() {
		creator = meta.From
	}
	chat := phoneJID(client, meta.From)
	if !meta.GroupJID.IsEmpty() {
		chat, group = meta.GroupJID, true
	}
	lc := &liveCall{call: Call{
		ID:        meta.CallID,
		ChatJID:   chat.String(),
		Creator:   phoneJID(client, creator).User,
		Timestamp: meta.Timestamp,
		IsFromMe:  isMe(client, creator),
		IsVideo:   video,
		IsGroup:   group,
		Result:    "missed", // until it is accepted
		Source:    "live",
	}}
	t.calls[meta.CallID] = lc
	t.save(store, lc, logger)
	fmt.Printf("[%s] call %s %s (%s)\n", meta.Timestamp.Format("2006-01-02 15:04:05"), map[bool]string{true: "→", false: "←"}[lc.call.IsFromMe], chat.User, map[bool]string{true: "video", false: "voice"}[video])
}

func (t *CallTracker) update(store *MessageStore, meta types.BasicCallMeta, logger waLog.Logger, change func(lc *liveCall)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	lc := t.calls[meta.CallID]
	if lc == nil {
		return // a call that started before the bridge did
	}
	change(lc)
	t.save(store, lc, logger)
}

// Handle records a live call event. It reports whether evt was one.
func (t *CallTracker) Handle(client *whatsmeow.Client, store *MessageStore, evt interface{}, logger waLog.Logger) bool {
	switch v := evt.(type) {
	case *events.CallOffer:
		video := v.Data != nil && v.Data.GetChildByTag("video").Tag == "video"
		t.offer(client, store, v.BasicCallMeta, video, false, logger)
	case *events.CallOfferNotice:
		t.offer(client, store, v.BasicCallMeta, v.Media == "video", v.Type == "group", logger)
	case *events.CallAccept:
		t.update(store, v.BasicCallMeta, logger, func(lc *liveCall) {
			lc.call.Result = "connected"
			lc.accepted = v.Timestamp
		})
	case *events.CallReject:
		t.update(store, v.BasicCallMeta, logger, func(lc *liveCall) {
			if lc.accepted.IsZero() {
				lc.call.Result = "rejected"
			}
		})
	case *events.CallTerminate:
		attrs := map[string]interface{}{}
		if v.Data != nil {
			attrs = v.Data.Attrs
		}
		fmt.Printf("call %s ended: reason %q, attributes %v\n", v.CallID, v.Reason, attrNames(attrs))
		t.update(store, v.BasicCallMeta, logger, func(lc *liveCall) {
			if d, ok := attrSeconds(attrs, "duration"); ok && d > 0 {
				lc.call.Duration = d
				lc.call.Result = "connected"
			} else if !lc.accepted.IsZero() {
				lc.call.Duration = int64(v.Timestamp.Sub(lc.accepted).Seconds())
			}
		})
		t.mu.Lock()
		delete(t.calls, v.CallID)
		t.mu.Unlock()
	default:
		return false
	}
	return true
}

// ---------------------------------------------------------------- history sync and app state

// storeHistoryCalls stores the call log records of a history sync.
func storeHistoryCalls(client *whatsmeow.Client, store *MessageStore, records []*waSyncAction.CallLogRecord, logger waLog.Logger) {
	n := 0
	for _, r := range records {
		if c, ok := callFromRecord(client, r); ok {
			if err := store.StoreCall(c); err != nil {
				logger.Warnf("Failed to store call: %v", err)
				continue
			}
			n++
		}
	}
	if n > 0 {
		fmt.Printf("History sync: stored %d calls.\n", n)
	}
}

// handleCallAppState stores a call_log app state mutation. It reports whether evt was one.
func handleCallAppState(client *whatsmeow.Client, store *MessageStore, evt *events.AppState, logger waLog.Logger) bool {
	if len(evt.Index) == 0 || evt.Index[0] != appstate.IndexCallLog || evt.SyncActionValue == nil {
		return false
	}
	if c, ok := callFromRecord(client, evt.GetCallLogAction().GetCallLogRecord()); ok {
		if err := store.StoreCall(c); err != nil {
			logger.Warnf("Failed to store call: %v", err)
		}
	}
	return true
}

// PatchSync is how one app state patch went in resyncAppState.
type PatchSync struct {
	Name  string `json:"name"`
	Calls int    `json:"calls"` // call log entries it stored
	Error string `json:"error,omitempty"`
}

// resyncAppState fetches every app state patch from scratch, so call_log entries already on the account are replayed. A patch
// that fails doesn't stop the others. EmitAppStateEventsOnFullSync must be on for the entries to reach the event handler.
func resyncAppState(client *whatsmeow.Client, count func() int) []PatchSync {
	var out []PatchSync
	for _, name := range appstate.AllPatchNames {
		before := count()
		p := PatchSync{Name: string(name)}
		if err := client.FetchAppState(context.Background(), name, true, false); err != nil {
			p.Error = err.Error()
		}
		p.Calls = count() - before
		out = append(out, p)
	}
	return out
}

func attrNames(attrs map[string]interface{}) []string {
	names := make([]string, 0, len(attrs))
	for k := range attrs {
		names = append(names, k)
	}
	return names
}

// attrSeconds reads a whole number of seconds from a stanza attribute.
func attrSeconds(attrs map[string]interface{}, key string) (int64, bool) {
	var n int64
	if _, err := fmt.Sscan(fmt.Sprint(attrs[key]), &n); err != nil || attrs[key] == nil {
		return 0, false
	}
	return n, true
}

// historyCall reads a call from a history sync message: a CallLogMessage or a missed-call stub.
func historyCall(client *whatsmeow.Client, chat types.JID, m *waWeb.WebMessageInfo) (Call, bool) {
	if m == nil || m.GetKey() == nil {
		return Call{}, false
	}
	id := m.GetKey().GetID()
	ts := time.Unix(int64(m.GetMessageTimestamp()), 0)
	if m.GetMessage() != nil {
		if c, ok := callFromMessage(client, id, chat, m.GetKey().GetFromMe(), ts, m.GetMessage()); ok {
			return c, true
		}
	}
	return callFromStub(client, id, chat, ts, m.GetMessageStubType())
}
