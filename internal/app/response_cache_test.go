package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

// responseCacheRequest 返回只含一句提问的小文本请求
func responseCacheRequest(id, text string) aistudio.GenerateRequest {
	return aistudio.GenerateRequest{
		ID: id, Model: "gemini",
		Contents: []aistudio.Content{{Role: aistudio.RoleUser, Parts: []aistudio.Part{{Text: text}}}},
	}
}

// generateResponseText 发起生成并返回事件流中的正文，遇到错误事件即失败
func generateResponseText(t *testing.T, service *trackedService, request aistudio.GenerateRequest) string {
	t.Helper()
	events, err := service.Generate(context.Background(), request)
	if err != nil {
		t.Fatalf("Generate(%s): %v", request.ID, err)
	}
	var text strings.Builder
	for event := range events {
		if event.Err != nil {
			t.Fatalf("Generate(%s): %v", request.ID, event.Err)
		}
		text.WriteString(event.Text)
	}
	return text.String()
}

// newResponseCacheService 创建开启响应缓存的生成服务，上游按 reply 回复，calls 计上游调用次数
func newResponseCacheService(
	t *testing.T, cfg config.Config, reply func(request aistudio.GenerateRequest) []aistudio.Event,
) (*trackedService, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	service := newRacingService(t, func(ctx context.Context, request aistudio.GenerateRequest) (<-chan aistudio.Event, error) {
		calls.Add(1)
		events := make(chan aistudio.Event, 4)
		for _, event := range reply(request) {
			events <- event
		}
		close(events)
		return events, nil
	})
	cfg.FirstEventHedge = "off"
	service.SetFirstEventPolicy(cfg)
	service.SetResponseCachePolicy(cfg)
	return service, &calls
}

// accountReply 返回正文为账户 ID 的正常完成响应
func accountReply(request aistudio.GenerateRequest) []aistudio.Event {
	return []aistudio.Event{
		{Kind: aistudio.EventText, Text: request.AccountID, ProviderModel: "gemini"},
		{Kind: aistudio.EventFinish, FinishReason: "stop"},
	}
}

// responseCachePost 经聊天补全接口发起一次请求，headers 为附加的请求头
func responseCachePost(t *testing.T, handler http.Handler, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body)
	}
	return response
}

// responseCacheChoices 返回聊天补全响应各选项的正文
func responseCacheChoices(t *testing.T, response *httptest.ResponseRecorder) []string {
	t.Helper()
	var completion struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &completion); err != nil || len(completion.Choices) == 0 {
		t.Fatalf("响应解析失败: %v %s", err, response.Body)
	}
	contents := make([]string, 0, len(completion.Choices))
	for _, choice := range completion.Choices {
		contents = append(contents, choice.Message.Content)
	}
	return contents
}

// TestResponseCacheHitSkipsUpstream 验证时间窗内模型与内容都相同的小请求直接回放，不再访问上游。
func TestResponseCacheHitSkipsUpstream(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	first := generateResponseText(t, service, responseCacheRequest("first", "介绍阳台薄荷"))
	if second := generateResponseText(t, service, responseCacheRequest("second", "介绍阳台薄荷")); second != first || calls.Load() != 1 {
		t.Fatalf("相同请求未命中: first=%q second=%q upstream=%d", first, second, calls.Load())
	}
	if other := generateResponseText(t, service, responseCacheRequest("other", "介绍阳台薄荷的浇水")); other == first || calls.Load() != 2 {
		t.Fatalf("不同内容命中了缓存: upstream=%d", calls.Load())
	}
	changed := responseCacheRequest("changed", "介绍阳台薄荷")
	changed.System = []string{"请用英文回答"}
	if changedText := generateResponseText(t, service, changed); changedText == first || calls.Load() != 3 {
		t.Fatalf("系统指令不同的请求命中了缓存: upstream=%d", calls.Load())
	}
}

// TestResponseCacheExpiresAfterTTL 验证缓存超过时间窗后失效，保存的时间窗与开关立即作用于已缓存的条目。
func TestResponseCacheExpiresAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config.Default()
		cfg.ResponseCacheTTLSeconds = 60
		service, calls := newResponseCacheService(t, cfg, accountReply)
		request := responseCacheRequest("ttl", "hi")
		generateResponseText(t, service, request)
		time.Sleep(30 * time.Second)
		generateResponseText(t, service, request)
		if calls.Load() != 1 {
			t.Fatalf("时间窗内未命中: upstream=%d", calls.Load())
		}
		time.Sleep(31 * time.Second)
		generateResponseText(t, service, request)
		if calls.Load() != 2 {
			t.Fatalf("超过时间窗仍命中: upstream=%d", calls.Load())
		}
		time.Sleep(10 * time.Second)
		cfg.ResponseCacheTTLSeconds = 5
		service.SetResponseCachePolicy(cfg)
		generateResponseText(t, service, request)
		if calls.Load() != 3 {
			t.Fatalf("缩短时间窗后仍命中: upstream=%d", calls.Load())
		}
		cfg.ResponseCache = false
		service.SetResponseCachePolicy(cfg)
		generateResponseText(t, service, request)
		if calls.Load() != 4 {
			t.Fatalf("关闭缓存后仍命中: upstream=%d", calls.Load())
		}
	})
}

// TestResponseCacheStoresOnlyCompletedResponses 验证只有正常完成、带正文或函数调用且不含媒体的响应被缓存。
func TestResponseCacheStoresOnlyCompletedResponses(t *testing.T) {
	text := func() aistudio.Event { return aistudio.Event{Kind: aistudio.EventText, Text: "ok"} }
	media := aistudio.Event{Kind: aistudio.EventMedia, Part: aistudio.Part{InlineData: &aistudio.Blob{MIME: "image/png", Data: make([]byte, 1<<20)}}}
	for _, test := range []struct {
		name   string
		events []aistudio.Event
		cached bool
	}{
		{"stop", []aistudio.Event{text(), {Kind: aistudio.EventFinish, FinishReason: "stop"}}, true},
		{"大写 STOP", []aistudio.Event{text(), {Kind: aistudio.EventFinish, FinishReason: "STOP"}}, true},
		{"达到输出上限", []aistudio.Event{text(), {Kind: aistudio.EventFinish, FinishReason: "max_tokens"}}, true},
		{"停止序列", []aistudio.Event{text(), {Kind: aistudio.EventFinish, FinishReason: "stop_sequence"}}, true},
		{"安全拦截", []aistudio.Event{{Kind: aistudio.EventFinish, FinishReason: "safety"}}, false},
		{"复述拦截", []aistudio.Event{text(), {Kind: aistudio.EventFinish, FinishReason: "recitation"}}, false},
		{"空结束原因", []aistudio.Event{text(), {Kind: aistudio.EventFinish}}, false},
		{"没有正文", []aistudio.Event{{Kind: aistudio.EventFinish, FinishReason: "stop"}}, false},
		{"带媒体", []aistudio.Event{text(), media, {Kind: aistudio.EventFinish, FinishReason: "stop"}}, false},
		{"函数调用之后的错误", []aistudio.Event{text(), {Kind: aistudio.EventFinish, FinishReason: "stop", TrailingError: errors.New("trailing")}}, false},
		{"上游错误", []aistudio.Event{{Kind: aistudio.EventError, Err: aistudio.ErrInvalidArgument}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			service, calls := newResponseCacheService(t, config.Default(), func(aistudio.GenerateRequest) []aistudio.Event { return test.events })
			for _, id := range []string{"first", "second"} {
				events, err := service.Generate(context.Background(), responseCacheRequest(id, "hi"))
				if err != nil {
					t.Fatal(err)
				}
				for range events {
				}
			}
			if cached := calls.Load() == 1; cached != test.cached {
				t.Fatalf("cached=%v, want %v (upstream=%d)", cached, test.cached, calls.Load())
			}
		})
	}
}

// TestResponseCacheAccountScope 验证没有限定账户的请求共用缓存，指定了账户的请求只命中该账户范围内产生的缓存。
func TestResponseCacheAccountScope(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	shared := generateResponseText(t, service, responseCacheRequest("shared", "hi"))
	bound := func(id string) aistudio.GenerateRequest {
		request := responseCacheRequest(id, "hi")
		request.AccountID = "d"
		return request
	}
	if first := generateResponseText(t, service, bound("bound-first")); first != "d" || calls.Load() != 2 {
		t.Fatalf("指定账户的请求命中了其他范围的缓存: text=%q upstream=%d", first, calls.Load())
	}
	if second := generateResponseText(t, service, bound("bound-second")); second != "d" || calls.Load() != 2 {
		t.Fatalf("指定账户的相同请求未命中: text=%q upstream=%d", second, calls.Load())
	}
	if other := generateResponseText(t, service, responseCacheRequest("shared-again", "hi")); other != shared || calls.Load() != 2 {
		t.Fatalf("没有限定账户的请求未命中自己范围内的缓存: text=%q upstream=%d", other, calls.Load())
	}
}

// TestResponseCachePinnedAccountHeader 验证 X-AIStudio-Account 指定账户的请求由该账户回答，只命中该账户范围内产生的缓存。
func TestResponseCachePinnedAccountHeader(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	handler := api.NewHandler(service, api.Config{Admin: &accessLogRecorder{}})
	const body = `{"model":"gemini","messages":[{"role":"user","content":"hi"}]}`
	pinned := map[string]string{"X-AIStudio-Account": "d"}
	unbound := responseCacheChoices(t, responseCachePost(t, handler, body, nil))
	first := responseCacheChoices(t, responseCachePost(t, handler, body, pinned))
	if calls.Load() != 2 || unbound[0] == "d" || first[0] != "d" {
		t.Fatalf("指定账户 d 的请求没有由 d 回答: unbound=%v pinned=%v upstream=%d", unbound, first, calls.Load())
	}
	if second := responseCacheChoices(t, responseCachePost(t, handler, body, pinned)); second[0] != "d" || calls.Load() != 2 {
		t.Fatalf("指定账户的相同请求未命中: pinned=%v upstream=%d", second, calls.Load())
	}
	if other := responseCacheChoices(t, responseCachePost(t, handler, body, nil)); other[0] != unbound[0] || calls.Load() != 2 {
		t.Fatalf("没有指定账户的请求未命中自己范围内的缓存: unbound=%v upstream=%d", other, calls.Load())
	}
}

// TestResponseCacheAPIKeyScope 验证所用 API key 绑定了账户的请求只在该范围内选号，只命中同一绑定范围内产生的缓存。
func TestResponseCacheAPIKeyScope(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	service.pool.SetAPIKeyAccounts(map[string][]string{"bound": {"c", "d"}})
	handler := api.NewHandler(service, api.Config{APIKey: "bound,free", Admin: &accessLogRecorder{}})
	const body = `{"model":"gemini","messages":[{"role":"user","content":"hi"}]}`
	free, bound := map[string]string{"X-API-Key": "free"}, map[string]string{"X-API-Key": "bound"}
	firstFree := responseCacheChoices(t, responseCachePost(t, handler, body, free))
	firstBound := responseCacheChoices(t, responseCachePost(t, handler, body, bound))
	if calls.Load() != 2 || firstFree[0] == "c" || firstFree[0] == "d" || firstBound[0] != "c" && firstBound[0] != "d" {
		t.Fatalf("两个账户范围没有各自访问上游: free=%v bound=%v upstream=%d", firstFree, firstBound, calls.Load())
	}
	secondFree := responseCacheChoices(t, responseCachePost(t, handler, body, free))
	secondBound := responseCacheChoices(t, responseCachePost(t, handler, body, bound))
	if calls.Load() != 2 || secondFree[0] != firstFree[0] || secondBound[0] != firstBound[0] {
		t.Fatalf("两个账户范围没有各自命中: free=%v bound=%v upstream=%d", secondFree, secondBound, calls.Load())
	}
}

// TestResponseCacheScopeChange 验证模型绑定的账户在运行中改变后，原范围内产生的缓存不再命中。
func TestResponseCacheScopeChange(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	service.pool.SetModelAccounts(map[string][]string{"gemini": {"c", "d"}})
	servedBy := func(accounts ...string) {
		t.Helper()
		if text := generateResponseText(t, service, responseCacheRequest("scope", "hi")); !slices.Contains(accounts, text) {
			t.Fatalf("回答没有来自绑定范围内的账户: text=%q accounts=%v", text, accounts)
		}
	}
	servedBy("c", "d")
	servedBy("c", "d")
	if calls.Load() != 1 {
		t.Fatalf("模型绑定范围内的相同请求未命中: upstream=%d", calls.Load())
	}
	service.pool.SetModelAccounts(map[string][]string{"gemini": {"a", "b"}})
	servedBy("a", "b")
	if calls.Load() != 2 {
		t.Fatalf("模型绑定改变后仍命中原范围的缓存: upstream=%d", calls.Load())
	}
	servedBy("a", "b")
	if calls.Load() != 2 {
		t.Fatalf("绑定改变后的相同请求未命中新范围内的缓存: upstream=%d", calls.Load())
	}
}

// TestResponseCacheSkipsMultiChoice 验证多选项请求的各选项始终访问上游、内容各自独立，也不记为命中缓存。
func TestResponseCacheSkipsMultiChoice(t *testing.T) {
	var served atomic.Int64
	service, _ := newResponseCacheService(t, config.Default(), func(request aistudio.GenerateRequest) []aistudio.Event {
		return []aistudio.Event{
			{Kind: aistudio.EventText, Text: request.AccountID + strconv.FormatInt(served.Add(1), 10), ProviderModel: "gemini"},
			{Kind: aistudio.EventFinish, FinishReason: "stop"},
		}
	})
	admin := &accessLogRecorder{}
	handler := api.NewHandler(service, api.Config{Admin: admin})
	const body = `{"model":"gemini","messages":[{"role":"user","content":"hi"}],"n":2}`
	for attempt := range 2 {
		choices := responseCacheChoices(t, responseCachePost(t, handler, body, nil))
		if len(choices) != 2 || choices[0] == choices[1] || served.Load() != int64(2*(attempt+1)) {
			t.Fatalf("第 %d 次请求的选项没有各自访问上游: choices=%v upstream=%d", attempt+1, choices, served.Load())
		}
		if admin.entries[len(admin.entries)-1].Cached {
			t.Fatalf("第 %d 次请求被记为命中缓存", attempt+1)
		}
	}
}

// TestResponseCacheSkipsHeavyInput 验证要求跳过的请求与工具声明超出上限的请求不缓存，工具声明很短的请求照常缓存。
func TestResponseCacheSkipsHeavyInput(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	skipped := responseCacheRequest("skipped", "hi")
	skipped.SkipResponseCache = true
	generateResponseText(t, service, skipped)
	generateResponseText(t, service, skipped)
	heavy := responseCacheRequest("heavy", "hi")
	heavy.Tools.Functions = []aistudio.FunctionDeclaration{{
		Name: "lookup", Description: strings.Repeat("tool ", responseCacheInputBytesPerToken*config.DefaultResponseCacheMaxInputTokens/len("tool ")),
	}}
	generateResponseText(t, service, heavy)
	generateResponseText(t, service, heavy)
	light := responseCacheRequest("light", "hi")
	light.Tools.Functions = []aistudio.FunctionDeclaration{{Name: "lookup", Description: "returns the weather of a city"}}
	generateResponseText(t, service, light)
	generateResponseText(t, service, light)
	if calls.Load() != 5 {
		t.Fatalf("upstream=%d, want 5", calls.Load())
	}
}

// TestResponseCacheExcludesImageModel 验证目录标记为图像生成的模型不参与响应缓存。
func TestResponseCacheExcludesImageModel(t *testing.T) {
	service := &trackedService{}
	service.pool = aistudio.NewAccountPool([]*aistudio.Account{{ID: "a", Models: []aistudio.Model{{ID: "gemini", Capabilities: map[string]bool{"chat_model": true}}}}}, 1)
	if !service.cacheableModel("gemini") {
		t.Fatal("普通文本模型被排除")
	}
	service.pool = aistudio.NewAccountPool([]*aistudio.Account{{ID: "a", Models: []aistudio.Model{{ID: "gemini", Capabilities: map[string]bool{"chat_model": true, "image_route": true}}}}}, 1)
	if service.cacheableModel("gemini") {
		t.Fatal("图像生成模型没有被排除")
	}
}

// TestResponseCacheInputLimit 验证输入超过 Token 上限的请求不缓存。
func TestResponseCacheInputLimit(t *testing.T) {
	cfg := config.Default()
	cfg.ResponseCacheMaxInputTokens = 20
	service, calls := newResponseCacheService(t, cfg, accountReply)
	generateResponseText(t, service, responseCacheRequest("small", "hi"))
	large := responseCacheRequest("large", strings.Repeat("阳台薄荷 ", 50))
	generateResponseText(t, service, large)
	generateResponseText(t, service, large)
	if calls.Load() != 3 {
		t.Fatalf("输入超过 Token 上限仍被缓存: upstream=%d", calls.Load())
	}
}

// TestResponseCacheSharesStreamAndUnary 验证流式与非流式请求共用同一条缓存。
func TestResponseCacheSharesStreamAndUnary(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), accountReply)
	unary := responseCacheRequest("unary", "hi")
	unary.Unary = true
	first := generateResponseText(t, service, unary)
	stream := responseCacheRequest("stream", "hi")
	if second := generateResponseText(t, service, stream); second != first || calls.Load() != 1 {
		t.Fatalf("流式请求未命中非流式缓存: first=%q second=%q upstream=%d", first, second, calls.Load())
	}
}

// TestResponseCacheStoreEvictsLeastRecentlyUsed 验证缓存达到条目上限时淘汰最久未用的条目，过期条目在查找时移除，缓存关闭后不再保存。
func TestResponseCacheStoreEvictsLeastRecentlyUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := &responseCache{}
		cache.policy.Store(&responseCachePolicy{enabled: true, ttl: time.Hour, maxInputTokens: 100})
		key := func(index int) responseCacheKey {
			return responseCacheKey{model: "gemini", digest: strconv.Itoa(index)}
		}
		for index := range responseCacheEntryLimit + 2 {
			cache.store(&responseCacheEntry{key: key(index), storedAt: time.Now()})
		}
		if cache.lookup(key(0), time.Now()) != nil || cache.lookup(key(1), time.Now()) != nil {
			t.Fatal("达到上限后没有淘汰最久未用的条目")
		}
		if cache.lookup(key(2), time.Now()) == nil {
			t.Fatal("上限内的条目被淘汰")
		}
		cache.store(&responseCacheEntry{key: key(responseCacheEntryLimit + 2), storedAt: time.Now()})
		if cache.lookup(key(3), time.Now()) != nil {
			t.Fatal("新条目没有淘汰最久未用的条目")
		}
		if cache.lookup(key(2), time.Now()) == nil {
			t.Fatal("刚使用过的条目被淘汰")
		}
		time.Sleep(time.Hour + time.Second)
		if cache.lookup(key(2), time.Now()) != nil {
			t.Fatal("过期条目仍命中")
		}
		// 其余过期条目占着名额，新条目存入时优先淘汰它们
		for index := responseCacheEntryLimit + 3; index <= responseCacheEntryLimit*2; index++ {
			cache.store(&responseCacheEntry{key: key(index), storedAt: time.Now()})
		}
		if cache.order.Len() != responseCacheEntryLimit {
			t.Fatalf("条目数=%d", cache.order.Len())
		}
		if cache.lookup(key(4), time.Now()) != nil || cache.lookup(key(responseCacheEntryLimit+2), time.Now()) != nil {
			t.Fatal("过期条目没有被淘汰")
		}
		if cache.lookup(key(responseCacheEntryLimit+3), time.Now()) == nil || cache.lookup(key(responseCacheEntryLimit*2), time.Now()) == nil {
			t.Fatal("未过期的新条目被淘汰")
		}
		cache.policy.Store(&responseCachePolicy{enabled: false, ttl: time.Hour, maxInputTokens: 100})
		cache.store(&responseCacheEntry{key: key(999999), storedAt: time.Now()})
		if _, stored := cache.entries[key(999999)]; stored {
			t.Fatal("缓存关闭后仍保存了响应")
		}
	})
}

// accessLogRecorder 记录公开请求的访问日志，其他管理操作为空实现。
type accessLogRecorder struct {
	api.AdminService
	entries []api.AccessLog
}

func (*accessLogRecorder) RecordAccessStart(api.AccessLog) {}

func (admin *accessLogRecorder) RecordAccessLog(entry api.AccessLog) {
	admin.entries = append(admin.entries, entry)
}

// TestResponseCacheHTTP 验证公开入口的相同请求第二次由缓存回答：流式与非流式内容一致，访问日志记为命中缓存且不记用量。
func TestResponseCacheHTTP(t *testing.T) {
	service, calls := newResponseCacheService(t, config.Default(), func(aistudio.GenerateRequest) []aistudio.Event {
		return []aistudio.Event{
			{Kind: aistudio.EventUsage, Usage: &aistudio.Usage{InputTokens: 30, OutputTokens: 100, TotalTokens: 130}},
			{Kind: aistudio.EventText, Text: "薄荷需要充足光照", ProviderModel: "gemini"},
			{Kind: aistudio.EventFinish, FinishReason: "stop"},
		}
	})
	admin := &accessLogRecorder{}
	handler := api.NewHandler(service, api.Config{Admin: admin})
	const question = `{"model":"gemini","messages":[{"role":"user","content":"请用80到120个中文字介绍阳台薄荷的光照、浇水和修剪。"}],"max_tokens":1024}`
	first := responseCacheChoices(t, responseCachePost(t, handler, question, nil))
	second := responseCacheChoices(t, responseCachePost(t, handler, question, nil))
	if first[0] != second[0] || calls.Load() != 1 {
		t.Fatalf("第二次请求没有由缓存回答: first=%q second=%q upstream=%d", first[0], second[0], calls.Load())
	}
	stream := responseCachePost(t, handler, strings.TrimSuffix(question, "}")+`,"stream":true}`, nil)
	if body := stream.Body.String(); !strings.Contains(body, "薄荷需要充足光照") || !strings.Contains(body, "data: [DONE]") || calls.Load() != 1 {
		t.Fatalf("流式请求没有由缓存回答: upstream=%d body=%s", calls.Load(), body)
	}
	if len(admin.entries) != 3 {
		t.Fatalf("访问日志条数=%d", len(admin.entries))
	}
	if origin, cached, streamed := admin.entries[0], admin.entries[1], admin.entries[2]; origin.Cached || origin.Usage == nil ||
		!cached.Cached || cached.Usage != nil || len(cached.Attempts) != 0 || cached.Account == "" || cached.FinishReason != "stop" ||
		!streamed.Cached || streamed.Usage != nil {
		t.Fatalf("访问日志不符合预期: origin=%+v cached=%+v streamed=%+v", origin, cached, streamed)
	}
	if state, _, _ := requestOutcome(admin.entries[1]); state != "cached" {
		t.Fatalf("命中缓存的状态=%q", state)
	}
}
