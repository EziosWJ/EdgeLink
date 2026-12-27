package opcua

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/awcullen/opcua/client"
	"github.com/awcullen/opcua/ua"
)

func fixture(t *testing.T) (config.OPCUAServer, *point.Store) {
	b := config.Bundle{Templates: []config.DeviceTemplate{{ID: "tpl", Tasks: []config.Task{{ID: "read", FunctionCode: 3, Quantity: 1}}, Points: []config.Point{{ID: "ua", TaskID: "read", DataType: "uint16", StaleAfterMS: 500}}}}, Devices: []config.DeviceInstance{{ID: "meter1", TemplateID: "tpl", Enabled: true}}}
	st, e := point.NewStore(&b)
	if e != nil {
		t.Fatal(e)
	}
	return config.OPCUAServer{Enabled: true, ListenAddr: "127.0.0.1:0", EndpointPath: "/edgelink", SecurityMode: "None", AllowAnonymous: true, Nodes: []config.OPCUANode{{ID: "n1", SourcePoint: "meter1.ua", DisplayName: "电压"}}}, st
}
func TestReadSubscribe(t *testing.T) {
	c, st := fixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, name := range []string{"电压", "改名"} {
		c.Nodes[0].DisplayName = name
		s, e := Start(c, st)
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		ch, e := client.Dial(ctx, s.Endpoint, client.WithInsecureSkipVerify(), client.WithSecurityPolicyURI(ua.SecurityPolicyURINone, ua.MessageSecurityModeNone))
		if e != nil {
			t.Fatal(e)
		}
		if *s.Status().Clients != 1 {
			t.Fatal(s.Status())
		}
		ns := s.srv.NamespaceManager().Add(Namespace)
		id := ua.NewNodeIDString(ns, "n1")
		for _, parent := range []ua.NodeID{ua.ObjectIDObjectsFolder, ua.NewNodeIDString(ns, "/"), ua.NewNodeIDString(ns, "/meter1")} {
			res, e := ch.Browse(ctx, &ua.BrowseRequest{NodesToBrowse: []ua.BrowseDescription{{NodeID: parent, BrowseDirection: ua.BrowseDirectionForward, ReferenceTypeID: ua.ReferenceTypeIDOrganizes, ResultMask: 63}}})
			if e != nil || len(res.Results[0].References) == 0 {
				t.Fatal("browse", res, e)
			}
			if parent == ua.NewNodeIDString(ns, "/meter1") && res.Results[0].References[0].DisplayName.Text != name {
				t.Fatal(res)
			}
		}
		item := ua.ReadValueID{NodeID: id, AttributeID: ua.AttributeIDValue}
		read := func() ua.DataValue {
			res, e := ch.Read(ctx, &ua.ReadRequest{NodesToRead: []ua.ReadValueID{item}, TimestampsToReturn: ua.TimestampsToReturnBoth})
			if e != nil {
				t.Fatal(e)
			}
			return res.Results[0]
		}
		if name == "改名" {
			if read().Value != float64(221) {
				t.Fatal(read())
			}
			ch.Close(ctx)
			return
		}
		if v := read(); v.StatusCode != ua.BadWaitingForInitialData {
			t.Fatal(v)
		}
		at := time.Now().UTC().Truncate(time.Millisecond)
		update := func(x byte) {
			st.ApplyTask("meter1", "read", modbus.TransactionResult{Response: modbus.Response{Function: 3, Data: []byte{0, x}}}, at)
		}
		update(220)
		if v := read(); v.Value != float64(220) || !v.SourceTimestamp.Equal(at) {
			t.Fatal(v)
		}
		w, e := ch.Write(ctx, &ua.WriteRequest{NodesToWrite: []ua.WriteValue{{NodeID: id, AttributeID: ua.AttributeIDValue, Value: ua.DataValue{Value: float64(99)}}}})
		if e != nil || w.Results[0] != ua.BadNotWritable || *s.Status().Errors == 0 {
			t.Fatal(w, e)
		}
		sub, e := ch.CreateSubscription(ctx, &ua.CreateSubscriptionRequest{RequestedPublishingInterval: 100, RequestedMaxKeepAliveCount: 5, RequestedLifetimeCount: 30, PublishingEnabled: true})
		if e != nil {
			t.Fatal(e)
		}
		mon, e := ch.CreateMonitoredItems(ctx, &ua.CreateMonitoredItemsRequest{SubscriptionID: sub.SubscriptionID, TimestampsToReturn: ua.TimestampsToReturnBoth, ItemsToCreate: []ua.MonitoredItemCreateRequest{{ItemToMonitor: item, MonitoringMode: ua.MonitoringModeReporting, RequestedParameters: ua.MonitoringParameters{ClientHandle: 1, QueueSize: 1, SamplingInterval: 50}}}})
		if e != nil || mon.Results[0].StatusCode.IsBad() {
			t.Fatal(mon, e)
		}
		check := func(x float64, status ua.StatusCode) {
			res, e := ch.Publish(ctx, &ua.PublishRequest{RequestHeader: ua.RequestHeader{TimeoutHint: 3000}})
			if e != nil || len(res.NotificationMessage.NotificationData) == 0 {
				t.Fatal(res, e)
			}
			v := res.NotificationMessage.NotificationData[0].(ua.DataChangeNotification).MonitoredItems[0].Value
			if v.Value != x || v.StatusCode != status || !v.SourceTimestamp.Equal(at) {
				t.Fatal(v)
			}
		}
		check(220, ua.Good)
		update(221)
		check(221, ua.Good)
		st.ScanStale(at.Add(time.Second))
		check(221, ua.UncertainLastUsableValue)
		// Wait for a pending Publish to observe the server disconnect before
		// releasing the client's socket.
		before := *s.Status().Requests
		pending := make(chan error, 1)
		go func() {
			_, e := ch.Publish(ctx, &ua.PublishRequest{RequestHeader: ua.RequestHeader{TimeoutHint: 3000}})
			pending <- e
		}()
		for *s.Status().Requests == before && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		s.Close()
		if e := <-pending; e != ua.BadSecureChannelClosed {
			t.Fatal("pending publish", e)
		}
		ch.Abort(ctx)
		if s.srv.SessionManager().Len() != 0 || s.srv.SubscriptionManager().Len() != 0 {
			t.Fatal("resources retained")
		}
	}
}
func TestSecure(t *testing.T) {
	c, st := fixture(t)
	root := t.TempDir()
	t.Setenv("EDGELINK_OPCUA_PKI", root)
	c.SecurityMode = "SignAndEncrypt"
	c.CertificateRef = "gateway"
	c.AllowAnonymous = false
	if _, e := Start(c, st); e == nil {
		t.Fatal("missing PKI accepted")
	}
	for _, name := range []string{"gateway", "trusted", "other"} {
		dir := filepath.Join(root, name)
		os.Mkdir(dir, 0700)
		if e := testPair(dir, "127.0.0.1"); e != nil {
			t.Fatal(e)
		}
	}
	trust, _ := os.ReadFile(filepath.Join(root, "trusted/server.pem"))
	os.WriteFile(filepath.Join(root, "gateway/trusted.pem"), trust, 0600)
	s, e := Start(c, st)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	for _, name := range []string{"trusted", "other"} {
		dir := filepath.Join(root, name)
		cert, key := filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key")
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		ch, e := client.Dial(ctx, s.Endpoint, client.WithSecurityPolicyURI(ua.SecurityPolicyURIBasic256Sha256, ua.MessageSecurityModeSignAndEncrypt), client.WithClientCertificatePaths(cert, key), client.WithX509IdentityPaths(cert, key), client.WithTrustedCertificatesPaths(filepath.Join(root, "gateway/server.pem"), ""))
		if e == nil {
			ch.Close(ctx)
		}
		cancel()
		if (e == nil) != (name == "trusted") {
			t.Fatal(name, e)
		}
	}
}
