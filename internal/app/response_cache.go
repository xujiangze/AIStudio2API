package app

import (
	"cmp"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

// responseCacheEntryLimit 是响应缓存的条目上限，达到上限时淘汰最久未用的条目
const responseCacheEntryLimit = 512

// responseCacheMaxTextBytes 是单条缓存响应正文的字节上限，超出的响应不缓存
const responseCacheMaxTextBytes = 128 << 10

// responseCacheInputBytesPerToken 用于分词前粗筛：请求文本字节数超过 Token 上限的该倍数时不再分词，按超出上限处理
const responseCacheInputBytesPerToken = 32

// cacheableFinishReasons 是可以缓存的结束原因，其余结束原因表示上游没有正常完成生成
var cacheableFinishReasons = []string{"stop", "stop_sequence", "max_tokens"}

// responseCachePolicy 是之后的请求使用的响应缓存设置，保存设置后立即替换
type responseCachePolicy struct {
	enabled        bool
	ttl            time.Duration
	maxInputTokens int64
}

// active 判断策略是否启用响应缓存
func (policy *responseCachePolicy) active() bool {
	return policy != nil && policy.enabled && policy.ttl > 0 && policy.maxInputTokens > 0
}

// responseCacheKey 是一条响应缓存的查找键：账户范围、模型与请求内容的摘要
type responseCacheKey struct {
	scope  string
	model  string
	digest string
}

// responseCacheEntry 是一条响应缓存：完整的事件流及其来源账户与通道，各次回放只读共享事件
type responseCacheEntry struct {
	key           responseCacheKey
	storedAt      time.Time
	accountID     string
	channel       string
	providerModel string
	finishReason  string
	toolCalls     int
	events        []aistudio.Event
}

// responseCache 按账户范围、模型与请求内容摘要保存小文本请求的完整响应，order 从最近使用到最久未用排列；策略只在运行时装配与保存设置时写入，没有策略时不使用缓存
type responseCache struct {
	policy  atomic.Pointer[responseCachePolicy]
	mu      sync.Mutex
	entries map[responseCacheKey]*list.Element
	order   list.List
}

// SetResponseCachePolicy 更新之后的请求使用的响应缓存设置
func (service *trackedService) SetResponseCachePolicy(cfg config.Config) {
	service.responseCache.policy.Store(&responseCachePolicy{
		enabled:        cfg.ResponseCache,
		ttl:            time.Duration(cfg.ResponseCacheTTLSeconds) * time.Second,
		maxInputTokens: int64(cfg.ResponseCacheMaxInputTokens),
	})
}

// cacheKey 返回请求的缓存查找键，不参与缓存的请求返回 false：要求跳过，输入 Token 超过上限，或带有附件、文件引用、实时工具、媒体设置、agent 任务与后台任务
func (service *trackedService) cacheKey(ctx context.Context, request aistudio.GenerateRequest) (responseCacheKey, bool) {
	modelID := strings.TrimPrefix(strings.TrimSpace(request.Model), "models/")
	policy := service.responseCache.policy.Load()
	if !policy.active() || request.SkipResponseCache || request.Background || !service.cacheableModel(modelID) ||
		len(request.Contents) == 0 || request.PreviousInteractionID != "" || request.AgentConfig != nil || request.Environment != nil ||
		!responseCacheTextOnly(request) {
		return responseCacheKey{}, false
	}
	scope := service.cacheScope(ctx, modelID, request.AccountID)
	if responseCacheInputBytes(request) > policy.maxInputTokens*responseCacheInputBytesPerToken {
		return responseCacheKey{}, false
	}
	if <-aistudio.StartInputTokenEstimate(request) > policy.maxInputTokens {
		return responseCacheKey{}, false
	}
	// 请求 ID 不决定生成结果，账户范围另计入查找键，流式与否等内部标记不参与序列化
	request.ID, request.AccountID = "", ""
	encoded, err := json.Marshal(request)
	if err != nil {
		return responseCacheKey{}, false
	}
	digest := sha256.Sum256(encoded)
	return responseCacheKey{scope: scope, model: modelID, digest: hex.EncodeToString(digest[:])}, true
}

// cacheableModel 判断模型是否为可缓存响应的普通前台模型：不是写代码助手、agent 与图像生成模型
func (service *trackedService) cacheableModel(modelID string) bool {
	return !service.pool.AssistantModel(modelID) && !service.pool.InteractionAgentModel(modelID) && !service.pool.ImageModel(modelID)
}

// cacheScope 返回请求选号范围的标识：指定了账户时为该账户，否则为所用 API key 与模型限定的账户集合，没有限定时为空串；范围不同的请求不共用缓存
func (service *trackedService) cacheScope(ctx context.Context, modelID, accountID string) string {
	selection := service.pool.ScopedSelection(ctx, aistudio.AccountSelection{ModelID: modelID, AccountID: strings.TrimSpace(accountID)})
	switch {
	case selection.AccountID != "":
		return "account=" + selection.AccountID
	case selection.AllowedAccountIDs == nil:
		return ""
	}
	accounts := slices.Clone(selection.AllowedAccountIDs)
	slices.Sort(accounts)
	return "accounts=" + strings.Join(accounts, ",")
}

// responseCacheInputBytes 返回请求中参与本地输入 Token 估算的文本字节数：系统指令、消息与生效的函数工具声明
func responseCacheInputBytes(request aistudio.GenerateRequest) int64 {
	size := requestInputBytes(request)
	if request.Tools.ToolConfig.Mode == "none" {
		return size
	}
	for _, function := range request.Tools.Functions {
		size += int64(len(function.Name) + len(function.Description) + len(function.Parameters) + len(function.Response))
	}
	return size
}

// responseCacheTextOnly 判断请求的输入与输出是否都只有文本：不含附件与文件引用，不带依赖实时外部状态的工具，不含媒体与语音设置
func responseCacheTextOnly(request aistudio.GenerateRequest) bool {
	generation := request.Config
	if generation.ImageConfig != nil || generation.VideoConfig != nil || generation.SpeechConfig != nil || generation.TranscriptionConfig != nil ||
		slices.ContainsFunc(generation.ResponseModalities, func(modality aistudio.ResponseModality) bool { return modality != aistudio.ResponseModalityText }) {
		return false
	}
	tools := request.Tools
	if len(tools.Google) > 0 || tools.GoogleSearch != nil || tools.URLContext != nil || tools.MapsWidget ||
		tools.ComputerUse != nil || len(tools.MCPServers) > 0 || len(tools.FileSearch) > 0 {
		return false
	}
	for _, content := range request.Contents {
		for _, part := range content.Parts {
			if part.InlineData != nil || part.ExternalMedia != nil || part.File != nil || part.Upload != nil {
				return false
			}
		}
	}
	return true
}

// lookup 返回键对应的未过期缓存，过期条目顺手移除
func (cache *responseCache) lookup(key responseCacheKey, now time.Time) *responseCacheEntry {
	policy := cache.policy.Load()
	cache.mu.Lock()
	defer cache.mu.Unlock()
	element, ok := cache.entries[key]
	if !ok {
		return nil
	}
	entry := element.Value.(*responseCacheEntry)
	if !policy.active() || now.Sub(entry.storedAt) >= policy.ttl {
		cache.removeLocked(element)
		return nil
	}
	cache.order.MoveToFront(element)
	return entry
}

// store 保存一条完整响应并替换同键的旧条目，达到上限时淘汰最久未用的条目；缓存关闭时不保存
func (cache *responseCache) store(entry *responseCacheEntry) {
	if !cache.policy.Load().active() {
		return
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if element, ok := cache.entries[entry.key]; ok {
		element.Value = entry
		cache.order.MoveToFront(element)
		return
	}
	if cache.entries == nil {
		cache.entries = make(map[responseCacheKey]*list.Element)
	}
	for cache.order.Len() >= responseCacheEntryLimit {
		cache.removeLocked(cache.order.Back())
	}
	cache.entries[entry.key] = cache.order.PushFront(entry)
}

// removeLocked 移除一个条目，调用方持有 mu
func (cache *responseCache) removeLocked(element *list.Element) {
	delete(cache.entries, element.Value.(*responseCacheEntry).key)
	cache.order.Remove(element)
}

// cachedResponse 记录一次生成发给客户端的完整事件流，正常完成时转为响应缓存的条目
type cachedResponse struct {
	entry         responseCacheEntry
	textBytes     int
	contentEvents int
	media         bool
	complete      bool
}

// record 记入一个发给客户端的事件，结束事件到达时判断响应是否可以缓存：正常完成，有正文或函数调用，没有媒体，正文不太大
func (response *cachedResponse) record(event aistudio.Event, lease *aistudio.AccountLease) {
	response.entry.events = append(response.entry.events, event)
	switch event.Kind {
	case aistudio.EventText:
		response.textBytes += len(event.Text)
		response.contentEvents++
	case aistudio.EventToolCall:
		response.entry.toolCalls++
		response.contentEvents++
	case aistudio.EventMedia:
		response.media = true
	case aistudio.EventFinish:
		response.entry.accountID, response.entry.channel = lease.Account().ID, string(lease.Channel())
		response.entry.providerModel = strings.TrimPrefix(event.ProviderModel, "models/")
		response.entry.finishReason = event.FinishReason
		response.complete = !response.media && event.TrailingError == nil && response.contentEvents > 0 && response.textBytes <= responseCacheMaxTextBytes &&
			slices.Contains(cacheableFinishReasons, strings.ToLower(strings.TrimSpace(event.FinishReason)))
	}
}

// stored 返回记录完的响应对应的缓存条目，storedAt 为保存时刻
func (response *cachedResponse) stored(storedAt time.Time) *responseCacheEntry {
	entry := response.entry
	entry.storedAt = storedAt
	return &entry
}

// replayCached 回放缓存的响应事件流并按命中缓存完成请求记录，不占用账户
func (service *trackedService) replayCached(
	requestCtx context.Context, cancel context.CancelFunc, generationStartedAt time.Time, request aistudio.GenerateRequest, entry *responseCacheEntry,
) <-chan aistudio.Event {
	now := time.Now()
	label := entry.accountID
	if account, err := service.pool.Account(entry.accountID); err == nil {
		label = cmp.Or(account.Config.Label, label)
	}
	var firstOutput int64
	if usage := entry.events[0].FrameUsage; usage != nil {
		firstOutput = usage.OutputTokens + usage.ReasoningTokens
	}
	api.MarkAccessLogScheduled(requestCtx)
	api.SetAccessLogChannel(requestCtx, entry.channel)
	api.SetAccessLogTarget(requestCtx, entry.providerModel, label)
	api.SetAccessLogFirstEvent(requestCtx, now.Sub(generationStartedAt), firstOutput)
	api.SetAccessLogFinishReason(requestCtx, entry.finishReason)
	api.SetAccessLogGenerationResult(requestCtx, nil, entry.toolCalls)
	api.MarkAccessLogCached(requestCtx)
	service.requests.markRunning(request.ID, entry.accountID, label)
	service.requests.markChannel(request.ID, entry.channel)
	service.requests.markData(request.ID, now)
	service.requests.logRequestProgress(request.ID, label, "INFO", "回放缓存响应", "stored", now.Sub(entry.storedAt).Round(time.Second), "model", request.Model)
	service.requests.finish(request.ID, "cached")
	cancel()
	events := make(chan aistudio.Event, len(entry.events))
	for _, event := range entry.events {
		events <- event
	}
	close(events)
	return events
}
