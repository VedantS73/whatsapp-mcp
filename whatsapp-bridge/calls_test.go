package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func testSetup(t *testing.T) (*whatsmeow.Client, *MessageStore) {
	t.Helper()
	dir := t.TempDir()
	db, err := sql.Open("sqlite3", "file:"+filepath.Join(dir, "messages.db")+"?_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	if err := createCallsTable(db); err != nil {
		t.Fatal(err)
	}
	container, err := sqlstore.New(context.Background(), "sqlite3", "file:"+filepath.Join(dir, "device.db")+"?_foreign_keys=on", waLog.Noop)
	if err != nil {
		t.Fatal(err)
	}
	device := container.NewDevice()
	me := types.NewJID("491700000001", types.DefaultUserServer)
	device.ID = &me
	return whatsmeow.NewClient(device, waLog.Noop), &MessageStore{db: db}
}

func getCall(t *testing.T, s *MessageStore, id string) Call {
	t.Helper()
	var c Call
	err := s.db.QueryRow(`SELECT id, chat_jid, creator, is_from_me, is_video, is_group, result, duration, source FROM calls WHERE id = ?`, id).
		Scan(&c.ID, &c.ChatJID, &c.Creator, &c.IsFromMe, &c.IsVideo, &c.IsGroup, &c.Result, &c.Duration, &c.Source)
	if err != nil {
		t.Fatalf("call %s: %v", id, err)
	}
	return c
}

func TestRecordIncomingAndOutgoing(t *testing.T) {
	client, s := testSetup(t)
	in := &waSyncAction.CallLogRecord{
		CallID: proto.String("A1"), CallCreatorJID: proto.String("491700000002@s.whatsapp.net"),
		IsIncoming: proto.Bool(true), IsVideo: proto.Bool(true), StartTime: proto.Int64(1765000000000),
		Duration: proto.Int64(125), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum(),
	}
	out := &waSyncAction.CallLogRecord{
		CallID: proto.String("B2"), CallCreatorJID: proto.String("491700000001@s.whatsapp.net"),
		IsIncoming: proto.Bool(false), StartTime: proto.Int64(1765000100), CallResult: waSyncAction.CallLogRecord_MISSED.Enum(),
		Participants: []*waSyncAction.CallLogRecord_ParticipantInfo{
			{UserJID: proto.String("491700000001@s.whatsapp.net")},
			{UserJID: proto.String("491700000003@s.whatsapp.net")},
		},
	}
	storeHistoryCalls(client, s, []*waSyncAction.CallLogRecord{in, out}, waLog.Noop)

	a := getCall(t, s, "A1")
	if a.ChatJID != "491700000002@s.whatsapp.net" || a.IsFromMe || !a.IsVideo || a.Result != "connected" || a.Duration != 125 || a.Source != "record" {
		t.Errorf("incoming: %+v", a)
	}
	b := getCall(t, s, "B2")
	if b.ChatJID != "491700000003@s.whatsapp.net" || !b.IsFromMe || b.IsGroup || b.Result != "missed" {
		t.Errorf("outgoing: %+v", b)
	}
}

func TestBetterSourceWins(t *testing.T) {
	client, s := testSetup(t)
	ts := time.Unix(1765000000, 0)
	tr := NewCallTracker()
	meta := types.BasicCallMeta{From: types.NewJID("491700000002", types.DefaultUserServer), Timestamp: ts, CallID: "C3"}
	tr.Handle(client, s, &events.CallOffer{BasicCallMeta: meta}, waLog.Noop)
	if c := getCall(t, s, "C3"); c.Result != "missed" || c.Source != "live" {
		t.Fatalf("offer: %+v", c)
	}
	accept := meta
	accept.Timestamp = ts.Add(5 * time.Second)
	tr.Handle(client, s, &events.CallAccept{BasicCallMeta: accept}, waLog.Noop)
	end := meta
	end.Timestamp = ts.Add(65 * time.Second)
	tr.Handle(client, s, &events.CallTerminate{BasicCallMeta: end}, waLog.Noop)
	if c := getCall(t, s, "C3"); c.Result != "connected" || c.Duration != 60 {
		t.Fatalf("live: %+v", c)
	}

	// A record for the same call replaces the live row; a later live row does not replace the record.
	storeHistoryCalls(client, s, []*waSyncAction.CallLogRecord{{
		CallID: proto.String("C3"), CallCreatorJID: proto.String("491700000002@s.whatsapp.net"), IsIncoming: proto.Bool(true),
		StartTime: proto.Int64(1765000000), Duration: proto.Int64(61), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum(),
	}}, waLog.Noop)
	s.StoreCall(Call{ID: "C3", ChatJID: "x", Result: "missed", Source: "live", Timestamp: ts})
	if c := getCall(t, s, "C3"); c.Duration != 61 || c.Source != "record" || c.ChatJID != "491700000002@s.whatsapp.net" {
		t.Fatalf("record should win: %+v", c)
	}
}

func TestMessagesAndStubs(t *testing.T) {
	client, s := testSetup(t)
	chat := types.NewJID("491700000002", types.DefaultUserServer)
	msg := &waProto.Message{CallLogMesssage: &waProto.CallLogMessage{
		IsVideo: proto.Bool(false), DurationSecs: proto.Int64(300), CallOutcome: waProto.CallLogMessage_CONNECTED.Enum(),
	}}
	hist := &waWeb.WebMessageInfo{
		Key:              &waProto.MessageKey{ID: proto.String("M1"), FromMe: proto.Bool(true)},
		MessageTimestamp: proto.Uint64(1765000000),
		Message:          msg,
	}
	if c, ok := historyCall(client, chat, hist); !ok || s.StoreCall(c) != nil {
		t.Fatal("call log message not read")
	}
	stub := &waWeb.WebMessageInfo{
		Key:              &waProto.MessageKey{ID: proto.String("M2")},
		MessageTimestamp: proto.Uint64(1765000500),
		MessageStubType:  waWeb.WebMessageInfo_CALL_MISSED_VIDEO.Enum(),
	}
	if c, ok := historyCall(client, chat, stub); !ok || s.StoreCall(c) != nil {
		t.Fatal("missed-call stub not read")
	}
	plain := &waWeb.WebMessageInfo{Key: &waProto.MessageKey{ID: proto.String("M3")}, MessageTimestamp: proto.Uint64(1), Message: &waProto.Message{Conversation: proto.String("hi")}}
	if _, ok := historyCall(client, chat, plain); ok {
		t.Fatal("a text message is not a call")
	}

	if c := getCall(t, s, "msg:M1"); !c.IsFromMe || c.Duration != 300 || c.Result != "connected" || c.Source != "message" {
		t.Errorf("message: %+v", c)
	}
	if c := getCall(t, s, "msg:M2"); c.IsFromMe || !c.IsVideo || c.Result != "missed" {
		t.Errorf("stub: %+v", c)
	}
}

func TestLiveDirectionSurvivesRecord(t *testing.T) {
	client, s := testSetup(t)
	ts := time.Unix(1765000000, 0)
	tr := NewCallTracker()
	caller := types.NewJID("491700000002", types.DefaultUserServer)
	meta := types.BasicCallMeta{From: caller, CallCreator: caller, Timestamp: ts, CallID: "D4"}
	tr.Handle(client, s, &events.CallOffer{BasicCallMeta: meta}, waLog.Noop)
	accept := meta
	accept.Timestamp = ts.Add(2 * time.Second)
	tr.Handle(client, s, &events.CallAccept{BasicCallMeta: accept}, waLog.Noop)
	end := meta
	end.Timestamp = ts.Add(3 * time.Second)
	tr.Handle(client, s, &events.CallTerminate{BasicCallMeta: end, Data: &waBinary.Node{Tag: "terminate", Attrs: waBinary.Attrs{"duration": "7"}}}, waLog.Noop)
	if c := getCall(t, s, "D4"); c.Duration != 7 || c.Result != "connected" || c.IsFromMe {
		t.Fatalf("stanza duration: %+v", c)
	}
	// The synced call log names the account as creator; the live row's direction stays.
	storeHistoryCalls(client, s, []*waSyncAction.CallLogRecord{{
		CallID: proto.String("D4"), CallCreatorJID: proto.String("491700000001@s.whatsapp.net"), StartTime: proto.Int64(1765000000),
		Duration: proto.Int64(8), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum(),
		Participants: []*waSyncAction.CallLogRecord_ParticipantInfo{{UserJID: proto.String("491700000002@s.whatsapp.net")}},
	}}, waLog.Noop)
	if c := getCall(t, s, "D4"); c.IsFromMe || c.ChatJID != "491700000002@s.whatsapp.net" || c.Duration != 8 || c.Source != "record" {
		t.Fatalf("live direction lost: %+v", c)
	}
}
