package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4"
)

type description struct {
	SDP  string `json:"sdp"`
	Type string `json:"type"`
}

type resetRequest struct {
	ChannelCount        int    `json:"channelCount"`
	DataChannelPriority string `json:"dataChannelPriority"`
	MaxPacketLifeTime   *uint16 `json:"maxPacketLifeTime"`
	MaxRetransmits      *uint16 `json:"maxRetransmits"`
	Ordered             bool   `json:"ordered"`
	PeerConnectionCount int    `json:"peerConnectionCount"`
	Role                string `json:"role"`
}

type descriptionsRequest struct {
	Descriptions []description `json:"descriptions"`
}

type sendRequest struct {
	BufferPollMs int   `json:"bufferPollMs"`
	Bytes        int64 `json:"bytes"`
	ChunkBytes   int   `json:"chunkBytes"`
	HighWater    int   `json:"highWater"`
	LowWater     int   `json:"lowWater"`
}

type warmupRequest struct {
	Bytes   int `json:"bytes"`
	Packets int `json:"packets"`
}

type waitRequest struct {
	Bytes int64 `json:"bytes"`
}

type senderResult struct {
	Bytes                    int64   `json:"bytes"`
	DrainWaitMs              float64 `json:"drainWaitMs"`
	ElapsedMs                float64 `json:"elapsedMs"`
	MaxBufferedAmount        uint64  `json:"maxBufferedAmount"`
	MaxBufferedOverHighWater uint64  `json:"maxBufferedOverHighWater"`
	MaxTotalBufferedAmount   uint64  `json:"maxTotalBufferedAmount"`
	SendCalls                int64   `json:"sendCalls"`
	WaitMs                   float64 `json:"waitMs"`
	Waits                    int64   `json:"waits"`
}

type receiverResult struct {
	Bytes     int64   `json:"bytes"`
	ElapsedMs float64 `json:"elapsedMs"`
	Messages  int64   `json:"messages"`
}

type peerConnectionState struct {
	pc       *webrtc.PeerConnection
	channels []*webrtc.DataChannel
}

type serverState struct {
	mu                   sync.Mutex
	api                  *webrtc.API
	role                 string
	pcs                  []*peerConnectionState
	receivedBytes        atomic.Int64
	receivedMessages     atomic.Int64
	receiverWaitTarget   int64
	receiverWaitStartB   int64
	receiverWaitStartMsg int64
	receiverWaitCh       chan struct{}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "HTTP listen address")
	flag.Parse()

	settingEngine := webrtc.SettingEngine{}
	settingEngine.SetEphemeralUDPPortRange(10000, 65000)
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settingEngine))
	state := &serverState{api: api}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /reset", state.handleReset)
	mux.HandleFunc("POST /offers", state.handleOffers)
	mux.HandleFunc("POST /answers", state.handleAnswers)
	mux.HandleFunc("POST /accept-answers", state.handleAcceptAnswers)
	mux.HandleFunc("POST /warmup", state.handleWarmup)
	mux.HandleFunc("POST /send", state.handleSend)
	mux.HandleFunc("POST /wait", state.handleWait)

	server := &http.Server{Addr: *addr, Handler: mux}
	log.Printf("pion-peer listening on %s", *addr)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func (s *serverState) handleReset(w http.ResponseWriter, r *http.Request) {
	var req resetRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.PeerConnectionCount <= 0 {
		req.PeerConnectionCount = 1
	}
	if req.ChannelCount <= 0 {
		req.ChannelCount = 1
	}
	if req.Role != "sender" && req.Role != "receiver" {
		http.Error(w, "role must be sender or receiver", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
	s.role = req.Role
	s.receivedBytes.Store(0)
	s.receivedMessages.Store(0)
	s.receiverWaitCh = nil

	for index := 0; index < req.PeerConnectionCount; index++ {
		pc, err := s.api.NewPeerConnection(webrtc.Configuration{})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		entry := &peerConnectionState{pc: pc}
		if req.Role == "receiver" {
			pc.OnDataChannel(func(dc *webrtc.DataChannel) {
				s.installReceiverChannel(dc)
			})
		}
		s.pcs = append(s.pcs, entry)
	}

	if req.Role == "sender" {
		for index := 0; index < req.ChannelCount; index++ {
			pc := s.pcs[index%len(s.pcs)].pc
			options := &webrtc.DataChannelInit{Ordered: &req.Ordered}
			if req.MaxPacketLifeTime != nil {
				options.MaxPacketLifeTime = req.MaxPacketLifeTime
			}
			if req.MaxRetransmits != nil {
				options.MaxRetransmits = req.MaxRetransmits
			}
			dc, err := pc.CreateDataChannel(fmt.Sprintf("filesplus-baseline-bytes-%d", index), options)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			s.pcs[index%len(s.pcs)].channels = append(s.pcs[index%len(s.pcs)].channels, dc)
		}
	}

	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *serverState) handleOffers(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	pcs := append([]*peerConnectionState(nil), s.pcs...)
	s.mu.Unlock()

	descriptions := make([]description, 0, len(pcs))
	for _, entry := range pcs {
		offer, err := entry.pc.CreateOffer(nil)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		gatherComplete := webrtc.GatheringCompletePromise(entry.pc)
		if err := entry.pc.SetLocalDescription(offer); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		<-gatherComplete
		descriptions = append(descriptions, toDescription(*entry.pc.LocalDescription()))
	}
	writeJSON(w, map[string]any{"descriptions": descriptions})
}

func (s *serverState) handleAnswers(w http.ResponseWriter, r *http.Request) {
	var req descriptionsRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	s.mu.Lock()
	pcs := append([]*peerConnectionState(nil), s.pcs...)
	s.mu.Unlock()
	if len(req.Descriptions) != len(pcs) {
		http.Error(w, "description count does not match peer connection count", http.StatusBadRequest)
		return
	}

	answers := make([]description, 0, len(pcs))
	for index, entry := range pcs {
		if err := entry.pc.SetRemoteDescription(fromDescription(req.Descriptions[index])); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		answer, err := entry.pc.CreateAnswer(nil)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		gatherComplete := webrtc.GatheringCompletePromise(entry.pc)
		if err := entry.pc.SetLocalDescription(answer); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		<-gatherComplete
		answers = append(answers, toDescription(*entry.pc.LocalDescription()))
	}
	writeJSON(w, map[string]any{"descriptions": answers})
}

func (s *serverState) handleAcceptAnswers(w http.ResponseWriter, r *http.Request) {
	var req descriptionsRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	s.mu.Lock()
	pcs := append([]*peerConnectionState(nil), s.pcs...)
	s.mu.Unlock()
	if len(req.Descriptions) != len(pcs) {
		http.Error(w, "description count does not match peer connection count", http.StatusBadRequest)
		return
	}
	for index, entry := range pcs {
		if err := entry.pc.SetRemoteDescription(fromDescription(req.Descriptions[index])); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if err := waitForOpenChannels(pcs, 30*time.Second); err != nil {
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *serverState) handleWarmup(w http.ResponseWriter, r *http.Request) {
	var req warmupRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Packets <= 0 || req.Bytes <= 0 {
		writeJSON(w, map[string]string{"status": "skipped"})
		return
	}
	channels := s.senderChannels()
	payload := make([]byte, req.Bytes)
	for index := 0; index < req.Packets; index++ {
		if err := channels[index%len(channels)].Send(payload); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if err := waitForDrain(channels, 20*time.Millisecond, 30*time.Second); err != nil {
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *serverState) handleSend(w http.ResponseWriter, r *http.Request) {
	var req sendRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.ChunkBytes <= 0 || req.Bytes < 0 {
		http.Error(w, "invalid byte counts", http.StatusBadRequest)
		return
	}
	if req.BufferPollMs <= 0 {
		req.BufferPollMs = 10
	}
	channels := s.senderChannels()
	for _, channel := range channels {
		channel.SetBufferedAmountLowThreshold(uint64(max(0, req.LowWater)))
	}
	chunk := make([]byte, req.ChunkBytes)
	for index := range chunk {
		chunk[index] = byte(index % 251)
	}

	startedAt := time.Now()
	var sentBytes int64
	var sendCalls int64
	var maxBuffered uint64
	var maxTotalBuffered uint64
	var maxOverHighWater uint64
	var waits int64
	var waitDuration time.Duration
	nextChannel := 0

	observe := func() {
		var total uint64
		for _, channel := range channels {
			buffered := channel.BufferedAmount()
			total += buffered
			if buffered > maxBuffered {
				maxBuffered = buffered
			}
			if over := buffered - min(buffered, uint64(max(0, req.HighWater))); over > maxOverHighWater {
				maxOverHighWater = over
			}
		}
		if total > maxTotalBuffered {
			maxTotalBuffered = total
		}
	}

	for sentBytes < req.Bytes {
		nextBytes := min64(int64(len(chunk)), req.Bytes-sentBytes)
		channel := channels[nextChannel]
		nextChannel = (nextChannel + 1) % len(channels)
		if channel.BufferedAmount()+uint64(nextBytes) > uint64(max(0, req.HighWater)) {
			waits++
			waitStarted := time.Now()
			for channel.BufferedAmount() > uint64(max(0, req.LowWater)) {
				time.Sleep(time.Duration(req.BufferPollMs) * time.Millisecond)
				observe()
			}
			waitDuration += time.Since(waitStarted)
		}
		observe()
		if err := channel.Send(chunk[:nextBytes]); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		sentBytes += nextBytes
		sendCalls++
		observe()
	}

	drainStarted := time.Now()
	if err := waitForDrain(channels, time.Duration(req.BufferPollMs)*time.Millisecond, 2*time.Minute); err != nil {
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
		return
	}
	result := senderResult{
		Bytes:                    sentBytes,
		DrainWaitMs:              ms(time.Since(drainStarted)),
		ElapsedMs:                ms(time.Since(startedAt)),
		MaxBufferedAmount:        maxBuffered,
		MaxBufferedOverHighWater: maxOverHighWater,
		MaxTotalBufferedAmount:   maxTotalBuffered,
		SendCalls:                sendCalls,
		WaitMs:                   ms(waitDuration),
		Waits:                    waits,
	}
	writeJSON(w, result)
}

func (s *serverState) handleWait(w http.ResponseWriter, r *http.Request) {
	var req waitRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	startedAt := time.Now()
	startBytes := s.receivedBytes.Load()
	startMessages := s.receivedMessages.Load()
	target := startBytes + req.Bytes
	if s.receivedBytes.Load() < target {
		ch := make(chan struct{})
		s.mu.Lock()
		s.receiverWaitTarget = target
		s.receiverWaitStartB = startBytes
		s.receiverWaitStartMsg = startMessages
		s.receiverWaitCh = ch
		s.mu.Unlock()
		if s.receivedBytes.Load() >= target {
			s.signalReceiverWait()
		}
		select {
		case <-ch:
		case <-time.After(10 * time.Minute):
			http.Error(w, "timed out waiting for receiver bytes", http.StatusGatewayTimeout)
			return
		}
	}
	writeJSON(w, receiverResult{
		Bytes:     s.receivedBytes.Load() - startBytes,
		ElapsedMs: ms(time.Since(startedAt)),
		Messages:  s.receivedMessages.Load() - startMessages,
	})
}

func (s *serverState) installReceiverChannel(dc *webrtc.DataChannel) {
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		s.receivedBytes.Add(int64(len(msg.Data)))
		s.receivedMessages.Add(1)
		s.signalReceiverWait()
	})
}

func (s *serverState) signalReceiverWait() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.receiverWaitCh != nil && s.receivedBytes.Load() >= s.receiverWaitTarget {
		close(s.receiverWaitCh)
		s.receiverWaitCh = nil
	}
}

func (s *serverState) senderChannels() []*webrtc.DataChannel {
	s.mu.Lock()
	defer s.mu.Unlock()
	var channels []*webrtc.DataChannel
	for _, entry := range s.pcs {
		channels = append(channels, entry.channels...)
	}
	return channels
}

func (s *serverState) closeLocked() {
	for _, entry := range s.pcs {
		_ = entry.pc.Close()
	}
	s.pcs = nil
}

func waitForOpenChannels(pcs []*peerConnectionState, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for {
		allOpen := true
		for _, entry := range pcs {
			for _, channel := range entry.channels {
				if channel.ReadyState() != webrtc.DataChannelStateOpen {
					allOpen = false
				}
			}
		}
		if allOpen {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("timed out waiting for data channels to open")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func waitForDrain(channels []*webrtc.DataChannel, poll time.Duration, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for {
		drained := true
		for _, channel := range channels {
			if channel.BufferedAmount() > 0 {
				drained = false
				break
			}
		}
		if drained {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("timed out waiting for data channel drain")
		case <-time.After(poll):
		}
	}
}

func toDescription(desc webrtc.SessionDescription) description {
	return description{SDP: desc.SDP, Type: desc.Type.String()}
}

func fromDescription(desc description) webrtc.SessionDescription {
	return webrtc.SessionDescription{SDP: desc.SDP, Type: webrtc.NewSDPType(desc.Type)}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	defer r.Body.Close()
	if err := json.NewDecoder(r.Body).Decode(target); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func ms(duration time.Duration) float64 {
	return math.Round(float64(duration.Microseconds())) / 1000
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
