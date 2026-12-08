package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	sdk "github.com/FlyTOmeLight/agentic-kit-api/sdk/go/agenticv1"
	serrors "github.com/FlyTOmeLight/server-go/errors"
	"github.com/cloudwego/eino/schema"
	"golang.org/x/sync/semaphore"
)

const (
	attachmentMediaBudgetBytes = 64 << 20
	maxTurnEncodedMediaBytes   = 40 << 20
	maxTurnBudgetReservation   = 60 << 20 // 40 MiB encoded + 20 MiB single transient raw buffer <= 64 MiB
	presignRefreshSafetyMargin = 10 * time.Second
	maxAttachmentFetchRetries  = 2
	publicPDFFetchTimeout      = 30 * time.Second
	defaultPDFSafeFilename     = "document.pdf"
)

var attachmentMediaBudget = semaphore.NewWeighted(attachmentMediaBudgetBytes)

type attachmentErrorKind int

const (
	attachmentErrInvalid attachmentErrorKind = iota + 1
	attachmentErrForbidden
	attachmentErrUnavailable
)

type attachmentError struct {
	kind       attachmentErrorKind
	safeReason string
}

func (e *attachmentError) Error() string { return e.safeReason }

func newInvalidAttachmentError(reason string) error {
	return &attachmentError{kind: attachmentErrInvalid, safeReason: reason}
}

func newForbiddenAttachmentError(reason string) error {
	return &attachmentError{kind: attachmentErrForbidden, safeReason: reason}
}

func newUnavailableAttachmentError(reason string) error {
	return &attachmentError{kind: attachmentErrUnavailable, safeReason: reason}
}

func isRetryableAttachmentError(err error) bool {
	var ae *attachmentError
	return errors.As(err, &ae) && ae.kind == attachmentErrUnavailable
}

// AttachmentsPolicy controls Worker-side opt-in for direct Artifact attachments
// and native PDF validation/delivery. Both flags default to false.
type AttachmentsPolicy struct {
	ArtifactDirectEnabled bool
	PDFEnabled            bool
	TrustedModelOrigins   []string

	// AllowInsecureTestHTTP is for unit/integration tests only; config loading never sets it.
	AllowInsecureTestHTTP bool
}

// NormalizeModelOrigin normalizes an https://host[:port] origin for exact matching.
func NormalizeModelOrigin(raw string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", false
	}
	return formatOrigin(u), true
}

func formatOrigin(u *url.URL) string {
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	port := u.Port()
	if (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
		port = ""
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		return u.Scheme + "://" + host + ":" + port
	}
	return u.Scheme + "://" + host
}

// IsTrustedModelEndpoint reports whether modelBaseURL is allowed to receive
// private Artifact media or inline sensitive bytes.
func (p AttachmentsPolicy) IsTrustedModelEndpoint(modelBaseURL string) bool {
	u, err := url.Parse(strings.TrimSpace(modelBaseURL))
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return false
	}
	if u.Scheme != "https" && !(p.AllowInsecureTestHTTP && u.Scheme == "http") {
		return false
	}
	origin := formatOrigin(u)
	for _, allowed := range p.TrustedModelOrigins {
		allowedU, parseErr := url.Parse(strings.TrimSpace(allowed))
		if parseErr != nil || allowedU.Hostname() == "" {
			continue
		}
		if formatOrigin(allowedU) == origin {
			return true
		}
	}
	return false
}

// AttachmentAccessor fetches a presigned URL or inline bytes for a frozen
// Artifact attachment from the API control plane under the active lease.
type AttachmentAccessor interface {
	AccessAttachment(
		ctx context.Context,
		lease durable.Lease,
		artifactURI, mode string,
	) (*sdk.RunAttachmentAccess, error)
}

// HTTPAttachmentAccessor adapts sdk.ExecutionAPI to AttachmentAccessor.
type HTTPAttachmentAccessor struct {
	Client sdk.ExecutionAPI
}

func (a HTTPAttachmentAccessor) AccessAttachment(
	ctx context.Context,
	lease durable.Lease,
	artifactURI, mode string,
) (*sdk.RunAttachmentAccess, error) {
	if a.Client == nil {
		return nil, newUnavailableAttachmentError("control plane attachment accessor is not configured")
	}
	got, err := a.Client.AccessAttachment(ctx, &sdk.AccessRunAttachmentRequest{
		ID:          lease.RunID,
		WorkerID:    lease.WorkerID,
		Epoch:       lease.Epoch,
		ArtifactURI: artifactURI,
		Mode:        mode,
	})
	if err != nil {
		var apiErr *serrors.Error
		if errors.As(err, &apiErr) && apiErr.Status == http.StatusConflict && apiErr.Code == "LeaseLost" {
			return nil, durable.ErrLeaseLost
		}
		return nil, err
	}
	return got, nil
}

// presignedURLEntry stores only lightweight presigned URL metadata (never
// multi-MiB inline bytes) in memory for the current run/epoch.
type presignedURLEntry struct {
	kind      string
	url       string
	expiresAt time.Time
}

type attachmentCache struct {
	epoch int64
	urls  map[string]presignedURLEntry
}

func newAttachmentCache(epoch int64) *attachmentCache {
	return &attachmentCache{
		epoch: epoch,
		urls:  make(map[string]presignedURLEntry),
	}
}

func (c *attachmentCache) clear() {
	if c == nil {
		return
	}
	clear(c.urls)
}

func (s *execution) allowDirectArtifacts() bool {
	return s.attachmentsPolicy.ArtifactDirectEnabled &&
		s.attachmentAccessor != nil &&
		s.run.Spec.DirectArtifactAttachments &&
		s.attachmentsPolicy.IsTrustedModelEndpoint(s.run.Spec.Model.BaseURL)
}

func (s *execution) effectiveDirectModalities() []string {
	modalities := s.run.Spec.Model.InputModalities
	if s.attachmentsPolicy.PDFEnabled && s.pdfValidator != nil {
		return modalities
	}
	if len(modalities) == 0 {
		return nil
	}
	filtered := make([]string, 0, len(modalities))
	for _, m := range modalities {
		if m == "document" {
			continue
		}
		filtered = append(filtered, m)
	}
	if len(filtered) == 0 {
		return []string{"text"}
	}
	return filtered
}

func (s *execution) releaseAttachments() {
	if s.attachments != nil {
		s.attachments.clear()
	}
}

type pendingAttachmentWork struct {
	msgIdx      int
	partIdx     int
	placeholder string
	att         contextbuilder.Attachment
	isArtifact  bool
	isPDF       bool
}

type materializedItem struct {
	kind         string // "image", "video", "pdf"
	delivery     string // "url" or "inline"
	url          string
	expiresAt    time.Time
	dataURI      string
	encodedBytes int64
	filename     string
}

func estimateEncodedSize(rawSize int64, mediaType string) int64 {
	prefixLen := int64(len("data:") + len(mediaType) + len(";base64,"))
	return prefixLen + int64(base64.StdEncoding.EncodedLen(int(rawSize)))
}

// materializeDirectAttachments prepares all sensitive direct media parts
// (artifact:// images/videos/PDFs and public HTTPS PDFs) BEFORE InflightModel is
// persisted. It performs a single atomic process-wide budget acquisition before
// any inline/PDF download (preventing AB-BA deadlock and >64 MiB spikes),
// processes slow inline/PDF items BEFORE short-lived presigned URLs, and returns
// an *OutboundMedia whose Release() frees the turn's budget after the model call.
func (s *execution) materializeDirectAttachments(
	ctx context.Context,
	messages []*schema.Message,
	projected []contextbuilder.Message,
) (*OutboundMedia, error) {
	if len(messages) == 0 || len(messages) != len(projected) {
		return nil, nil
	}
	if s.attachments == nil || s.attachments.epoch != s.run.Epoch {
		s.releaseAttachments()
		s.attachments = newAttachmentCache(s.run.Epoch)
	}

	nonce := durable.NewID()
	slotSeq := 0
	var work []pendingAttachmentWork

	for msgIdx, proj := range projected {
		if len(proj.Attachments) == 0 {
			continue
		}
		msg := messages[msgIdx]
		if msg == nil || msg.Role != schema.User {
			continue
		}
		msg.Content = ""
		parts := make([]schema.MessageInputPart, 0, 1+len(proj.Attachments))
		parts = append(parts, schema.MessageInputPart{
			Type: schema.ChatMessagePartTypeText,
			Text: proj.Content,
		})
		for _, att := range proj.Attachments {
			isArtifact := strings.HasPrefix(att.URI, "artifact://")
			isPDF := att.Kind == "document" && att.MediaType == "application/pdf"
			if !isArtifact && !isPDF {
				uri := att.URI
				common := schema.MessagePartCommon{URL: &uri}
				switch att.Kind {
				case "image":
					parts = append(parts, schema.MessageInputPart{
						Type:  schema.ChatMessagePartTypeImageURL,
						Image: &schema.MessageInputImage{MessagePartCommon: common},
					})
				case "video":
					parts = append(parts, schema.MessageInputPart{
						Type:  schema.ChatMessagePartTypeVideoURL,
						Video: &schema.MessageInputVideo{MessagePartCommon: common},
					})
				}
				continue
			}
			slotSeq++
			placeholder := fmt.Sprintf("%s%s:%d", AttachmentSlotPrefix, nonce, slotSeq)
			partIdx := len(parts)
			parts = append(parts, schema.MessageInputPart{
				Type: schema.ChatMessagePartTypeText,
				Text: placeholder,
			})
			work = append(work, pendingAttachmentWork{
				msgIdx:      msgIdx,
				partIdx:     partIdx,
				placeholder: placeholder,
				att:         att,
				isArtifact:  isArtifact,
				isPDF:       isPDF,
			})
		}
		msg.UserInputMultiContent = parts
	}
	if len(work) == 0 {
		return nil, nil
	}

	// Pre-validate metadata and compute a single atomic worst-case memory reservation
	// across unique attachments before allocating any download buffers.
	var knownInlineEncoded int64
	var worstEncoded int64
	var maxSingleRaw int64
	seenKeys := make(map[string]struct{}, len(work))
	for _, w := range work {
		if w.isArtifact {
			if !s.allowDirectArtifacts() {
				return nil, newForbiddenAttachmentError("direct artifact attachment access is disabled")
			}
			if w.att.ID == "" || w.att.ArtifactURI == "" || w.att.URI != w.att.ArtifactURI ||
				w.att.SizeBytes <= 0 || w.att.SizeBytes > contextbuilder.MaxDirectArtifactBytes {
				return nil, newInvalidAttachmentError("invalid frozen artifact attachment metadata")
			}
			if w.isPDF && (!s.attachmentsPolicy.PDFEnabled || s.pdfValidator == nil) {
				return nil, newForbiddenAttachmentError("native PDF attachment delivery is disabled")
			}
			enc := estimateEncodedSize(w.att.SizeBytes, w.att.MediaType)
			if w.isPDF {
				knownInlineEncoded += enc
				if knownInlineEncoded > maxTurnEncodedMediaBytes {
					return nil, newInvalidAttachmentError(
						"total encoded attachment payload exceeds 40 MiB limit",
					)
				}
			}
			if _, dup := seenKeys["artifact:"+w.att.ArtifactURI]; !dup {
				seenKeys["artifact:"+w.att.ArtifactURI] = struct{}{}
				worstEncoded += enc
				if w.att.SizeBytes > maxSingleRaw {
					maxSingleRaw = w.att.SizeBytes
				}
			}
		} else {
			if !s.attachmentsPolicy.PDFEnabled || s.pdfValidator == nil {
				return nil, newForbiddenAttachmentError("native PDF attachment delivery is disabled")
			}
			u, err := url.Parse(w.att.URI)
			if err != nil || !isAllowedPublicPDFURL(u, s.attachmentsPolicy.AllowInsecureTestHTTP) {
				return nil, newInvalidAttachmentError(
					"PDF attachment URL is not an allowed public HTTPS URL",
				)
			}
			if _, dup := seenKeys["public:"+w.att.URI]; !dup {
				seenKeys["public:"+w.att.URI] = struct{}{}
				rawEst := int64(contextbuilder.MaxDirectPDFBytes)
				worstEncoded += estimateEncodedSize(rawEst, "application/pdf")
				if rawEst > maxSingleRaw {
					maxSingleRaw = rawEst
				}
			}
		}
	}

	// Account for both transient raw download + encoded peak and the 2x live copy
	// (OutboundMedia.Slots DataURI + single outbound HTTP JSON body) within the
	// 64 MiB process-wide budget.
	turnReserve := max(
		min(worstEncoded, int64(maxTurnEncodedMediaBytes))+maxSingleRaw,
		min(worstEncoded*2, maxTurnBudgetReservation),
	)
	if turnReserve > maxTurnBudgetReservation {
		turnReserve = maxTurnBudgetReservation
	}
	if err := attachmentMediaBudget.Acquire(ctx, turnReserve); err != nil {
		return nil, newUnavailableAttachmentError("worker attachment memory budget exhausted")
	}
	// On any error path below, release the full turnReserve cleanly.
	released := false
	releaseAll := func() {
		if !released && turnReserve > 0 {
			attachmentMediaBudget.Release(turnReserve)
			released = true
		}
	}

	// Phase 1: Materialize slow inline/PDF items FIRST (downloads + PDF subprocess validation).
	// Phase 2: Materialize auto/URL artifact images/videos LAST so short-lived presigned URLs
	// do not burn lifetime waiting for PDF downloads or validation.
	// Enforce the 40 MiB encoded turn cap incrementally inside the loop so we never
	// hold >40 MiB of encoded attachments across multiple auto->inline items.
	slotCountByKey := make(map[string]int64, len(seenKeys))
	for _, w := range work {
		key := "public:" + w.att.URI
		if w.isArtifact {
			key = "artifact:" + w.att.ArtifactURI
		}
		slotCountByKey[key]++
	}
	results := make(map[string]materializedItem, len(seenKeys))
	var runningEncoded int64
	for _, phase := range []string{"slow_inline", "fast_url"} {
		for _, w := range work {
			isSlow := w.isPDF || !w.isArtifact
			if (phase == "slow_inline") != isSlow {
				continue
			}
			key := "public:" + w.att.URI
			if w.isArtifact {
				key = "artifact:" + w.att.ArtifactURI
			}
			if _, done := results[key]; done {
				continue
			}
			var item materializedItem
			var err error
			remainingBudget := int64(maxTurnEncodedMediaBytes) - runningEncoded
			slotMult := slotCountByKey[key]
			if w.isArtifact {
				item, err = s.fetchArtifactItem(ctx, w.att, remainingBudget, slotMult)
			} else {
				item, err = s.fetchPublicPDFItem(ctx, w.att, remainingBudget, slotMult)
			}
			if err != nil {
				releaseAll()
				return nil, err
			}
			if item.delivery == "inline" {
				runningEncoded += item.encodedBytes * slotCountByKey[key]
				if runningEncoded > maxTurnEncodedMediaBytes {
					releaseAll()
					return nil, newInvalidAttachmentError(
						"total encoded attachment payload exceeds 40 MiB limit",
					)
				}
			}
			results[key] = item
		}
	}

	// Allow at most one refresh pass for any URL that aged during Phase 2,
	// then perform a pure zero-I/O final check over the entire final set.
	for _, w := range work {
		if !w.isArtifact {
			continue
		}
		key := "artifact:" + w.att.ArtifactURI
		item := results[key]
		if item.delivery != "url" || time.Until(item.expiresAt) >= s.presignSafetyMargin() {
			continue
		}
		delete(s.attachments.urls, w.att.ArtifactURI)
		refreshed, err := s.fetchArtifactItem(
			ctx,
			w.att,
			int64(maxTurnEncodedMediaBytes)-runningEncoded,
			slotCountByKey[key],
		)
		if err != nil {
			releaseAll()
			return nil, err
		}
		if refreshed.delivery == "inline" {
			runningEncoded += refreshed.encodedBytes * slotCountByKey[key]
			if runningEncoded > maxTurnEncodedMediaBytes {
				releaseAll()
				return nil, newInvalidAttachmentError(
					"total encoded attachment payload exceeds 40 MiB limit",
				)
			}
		}
		results[key] = refreshed
	}

	// Zero-I/O final check across all slots.
	now := time.Now()
	slots := make([]OutboundMediaPart, 0, len(work))
	var totalEncodedBytes int64
	for _, w := range work {
		key := "public:" + w.att.URI
		if w.isArtifact {
			key = "artifact:" + w.att.ArtifactURI
		}
		item := results[key]
		if item.delivery == "url" {
			if item.expiresAt.IsZero() || item.expiresAt.Sub(now) < s.presignSafetyMargin() {
				releaseAll()
				return nil, newUnavailableAttachmentError(
					"presigned attachment URL expired before dispatch",
				)
			}
		}
		if item.delivery == "inline" {
			totalEncodedBytes += item.encodedBytes
			if totalEncodedBytes > maxTurnEncodedMediaBytes {
				releaseAll()
				return nil, newInvalidAttachmentError(
					"total encoded attachment payload exceeds 40 MiB limit",
				)
			}
		}
		var expNano int64
		if !item.expiresAt.IsZero() {
			expNano = item.expiresAt.UnixNano()
		}
		slots = append(slots, OutboundMediaPart{
			MessageIndex: w.msgIdx,
			PartIndex:    w.partIdx,
			Placeholder:  w.placeholder,
			Kind:         item.kind,
			ArtifactURI:  w.att.ArtifactURI,
			URL:          item.url,
			ExpiresAt:    expNano,
			DataURI:      item.dataURI,
			EncodedBytes: item.encodedBytes,
			Filename:     item.filename,
		})
	}

	// Retain 2x totalEncodedBytes (capped by turnReserve) across the model HTTP
	// call to cover both OutboundMedia.Slots and the single outbound JSON body.
	keepReserve := min(totalEncodedBytes*2, turnReserve)
	if turnReserve > keepReserve {
		attachmentMediaBudget.Release(turnReserve - keepReserve)
	}
	released = true

	outbound := &OutboundMedia{Nonce: nonce, Slots: slots}
	outbound.setReserved(keepReserve)
	return outbound, nil
}

// refreshOutboundMedia verifies presigned URLs are still valid before a
// stream_options fallback or zero-consumption retry, refreshing each expiring
// unique ArtifactURI at most once, handling URL->inline transitions safely, and
// enforcing both the 40 MiB turn encoded limit and process 64 MiB byte budget.
func (s *execution) refreshOutboundMedia(ctx context.Context, media *OutboundMedia) (*OutboundMedia, error) {
	if media == nil || len(media.Slots) == 0 {
		return media, nil
	}
	// Identify unique artifact URIs whose presigned URL is missing or expiring soon.
	var staleURIs []string
	var maxRaw int64
	var maxNewEncoded int64
	for _, slot := range media.Slots {
		if slot.URL == "" || slot.ArtifactURI == "" {
			continue
		}
		if slot.ExpiresAt > 0 && time.Until(time.Unix(0, slot.ExpiresAt)) >= s.presignSafetyMargin() {
			continue
		}
		if !slices.Contains(staleURIs, slot.ArtifactURI) {
			att, ok := findRunAttachmentByURI(s.run.Spec.Attachments, slot.ArtifactURI)
			if !ok {
				return nil, newInvalidAttachmentError("frozen attachment missing from run manifest")
			}
			staleURIs = append(staleURIs, slot.ArtifactURI)
			if att.SizeBytes > maxRaw {
				maxRaw = att.SizeBytes
			}
			maxNewEncoded += estimateEncodedSize(att.SizeBytes, att.MediaType)
		}
	}
	if len(staleURIs) == 0 {
		return media, nil
	}

	// Keep existing inline bytes continuously accounted for in attachmentMediaBudget
	// (never release while media.Slots still holds large DataURIs).
	existingInline := int64(0)
	slotCountByURI := make(map[string]int64, len(staleURIs))
	for _, slot := range media.Slots {
		if slot.DataURI != "" {
			existingInline += slot.EncodedBytes
		}
		if slot.ArtifactURI != "" {
			slotCountByURI[slot.ArtifactURI]++
		}
	}
	needTotal := max(
		min(existingInline+maxNewEncoded, int64(maxTurnEncodedMediaBytes))+maxRaw,
		min((existingInline+maxNewEncoded)*2, maxTurnBudgetReservation),
	)
	if needTotal > maxTurnBudgetReservation {
		needTotal = maxTurnBudgetReservation
	}

	media.mu.Lock()
	held := media.reserved
	media.mu.Unlock()

	var totalHeld int64
	if held == 0 {
		if err := attachmentMediaBudget.Acquire(ctx, needTotal); err != nil {
			return nil, newUnavailableAttachmentError("worker attachment memory budget exhausted")
		}
		totalHeld = needTotal
	} else if needTotal > held {
		delta := needTotal - held
		if !attachmentMediaBudget.TryAcquire(delta) {
			return nil, newUnavailableAttachmentError("worker attachment memory budget busy during refresh")
		}
		media.setReserved(0)
		totalHeld = held + delta
	} else {
		media.setReserved(0)
		totalHeld = held
	}
	released := false
	releaseHeld := func() {
		if !released && totalHeld > 0 {
			attachmentMediaBudget.Release(totalHeld)
			released = true
		}
	}

	refreshedByURI := make(map[string]materializedItem, len(staleURIs))
	runningEncoded := existingInline
	for _, uri := range staleURIs {
		att, ok := findRunAttachmentByURI(s.run.Spec.Attachments, uri)
		if !ok {
			releaseHeld()
			return nil, newInvalidAttachmentError("frozen attachment missing from run manifest")
		}
		delete(s.attachments.urls, uri)
		item, err := s.fetchArtifactItem(
			ctx,
			contextbuilder.Attachment{
				ID: att.ID, Kind: string(att.Kind), URI: att.URI, Name: att.Name,
				MediaType: att.MediaType, SizeBytes: att.SizeBytes, ArtifactURI: att.ArtifactURI,
			},
			int64(maxTurnEncodedMediaBytes)-runningEncoded,
			slotCountByURI[uri],
		)
		if err != nil {
			releaseHeld()
			return nil, err
		}
		if item.delivery == "inline" {
			runningEncoded += item.encodedBytes * slotCountByURI[uri]
			if runningEncoded > maxTurnEncodedMediaBytes {
				releaseHeld()
				return nil, newInvalidAttachmentError(
					"total encoded attachment payload exceeds 40 MiB limit",
				)
			}
		}
		refreshedByURI[uri] = item
	}

	// Zero-I/O final check over the complete final slot set.
	now := time.Now()
	slots := slices.Clone(media.Slots)
	var totalEncoded int64
	for i := range slots {
		slot := &slots[i]
		if item, ok := refreshedByURI[slot.ArtifactURI]; ok {
			slot.URL = item.url
			slot.DataURI = item.dataURI
			slot.EncodedBytes = item.encodedBytes
			slot.Filename = item.filename
			if !item.expiresAt.IsZero() {
				slot.ExpiresAt = item.expiresAt.UnixNano()
			} else {
				slot.ExpiresAt = 0
			}
		}
		if slot.URL != "" {
			if slot.ExpiresAt == 0 || time.Unix(0, slot.ExpiresAt).Sub(now) < s.presignSafetyMargin() {
				releaseHeld()
				return nil, newUnavailableAttachmentError(
					"presigned attachment URL expired before redispatch",
				)
			}
		}
		if slot.DataURI != "" {
			totalEncoded += slot.EncodedBytes
			if totalEncoded > maxTurnEncodedMediaBytes {
				releaseHeld()
				return nil, newInvalidAttachmentError(
					"total encoded attachment payload exceeds 40 MiB limit",
				)
			}
		}
	}
	keepReserve := min(totalEncoded*2, totalHeld)
	if totalHeld > keepReserve {
		attachmentMediaBudget.Release(totalHeld - keepReserve)
	}
	released = true

	out := &OutboundMedia{Nonce: media.Nonce, Slots: slots}
	out.setReserved(keepReserve)
	return out, nil
}

func (s *execution) presignSafetyMargin() time.Duration {
	return presignRefreshSafetyMargin
}

func (s *execution) fetchArtifactItem(
	ctx context.Context,
	att contextbuilder.Attachment,
	remainingEncodedBudget, slotMult int64,
) (materializedItem, error) {
	if slotMult <= 0 {
		slotMult = 1
	}
	mode := "auto"
	kind := att.Kind
	if att.Kind == "document" {
		mode = "inline"
		kind = "pdf"
		if estimateEncodedSize(att.SizeBytes, att.MediaType)*slotMult > remainingEncodedBudget {
			return materializedItem{}, newInvalidAttachmentError(
				"total encoded attachment payload exceeds 40 MiB limit",
			)
		}
	} else if cached, ok := s.attachments.urls[att.ArtifactURI]; ok &&
		time.Until(cached.expiresAt) >= s.presignSafetyMargin() {
		return materializedItem{
			kind:      cached.kind,
			delivery:  "url",
			url:       cached.url,
			expiresAt: cached.expiresAt,
		}, nil
	}

	var res *sdk.RunAttachmentAccess
	var lastErr error
	for attempt := 0; attempt <= maxAttachmentFetchRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(attempt) * 250 * time.Millisecond
			select {
			case <-ctx.Done():
				return materializedItem{}, ctx.Err()
			case <-time.After(backoff):
			}
		}
		got, err := s.attachmentAccessor.AccessAttachment(ctx, s.run.Lease(), att.ArtifactURI, mode)
		if err == nil {
			res = got
			lastErr = nil
			break
		}
		mapped, retryable := classifyAttachmentAccessError(err)
		if !retryable {
			return materializedItem{}, mapped
		}
		lastErr = mapped
	}
	if lastErr != nil {
		return materializedItem{}, lastErr
	}

	if res.Delivery == "url" {
		if mode == "inline" || kind == "pdf" || res.URL == "" || res.ExpiresAt.IsZero() ||
			!res.ExpiresAt.After(time.Now().Add(s.presignSafetyMargin())) {
			return materializedItem{}, newUnavailableAttachmentError(
				"presigned attachment URL expired or invalid",
			)
		}
		s.redactor.RegisterURL(res.URL)
		s.attachments.urls[att.ArtifactURI] = presignedURLEntry{
			kind:      kind,
			url:       res.URL,
			expiresAt: res.ExpiresAt,
		}
		return materializedItem{
			kind:      kind,
			delivery:  "url",
			url:       res.URL,
			expiresAt: res.ExpiresAt,
		}, nil
	}

	if res.Delivery != "inline" || int64(len(res.Data)) != att.SizeBytes {
		return materializedItem{}, newInvalidAttachmentError("inline artifact attachment size mismatch")
	}
	if estimateEncodedSize(int64(len(res.Data)), att.MediaType)*slotMult > remainingEncodedBudget {
		res.Data = nil
		return materializedItem{}, newInvalidAttachmentError(
			"total encoded attachment payload exceeds 40 MiB limit",
		)
	}
	return s.encodeInlineItem(ctx, kind, att.MediaType, att.Name, res.Data)
}

func (s *execution) fetchPublicPDFItem(
	ctx context.Context,
	att contextbuilder.Attachment,
	remainingEncodedBudget, slotMult int64,
) (materializedItem, error) {
	if slotMult <= 0 {
		slotMult = 1
	}
	client := s.publicPDFClient
	if client == nil {
		client = defaultPublicPDFClient
	}
	var raw []byte
	var lastErr error
	for attempt := 0; attempt <= maxAttachmentFetchRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(attempt) * 250 * time.Millisecond
			select {
			case <-ctx.Done():
				return materializedItem{}, ctx.Err()
			case <-time.After(backoff):
			}
		}
		data, err := fetchBoundedPublicPDF(ctx, client, att.URI)
		if err == nil {
			raw = data
			lastErr = nil
			break
		}
		if !isRetryableAttachmentError(err) {
			return materializedItem{}, err
		}
		lastErr = err
	}
	if lastErr != nil {
		return materializedItem{}, lastErr
	}
	if estimateEncodedSize(int64(len(raw)), "application/pdf")*slotMult > remainingEncodedBudget {
		raw = nil
		return materializedItem{}, newInvalidAttachmentError(
			"total encoded attachment payload exceeds 40 MiB limit",
		)
	}
	return s.encodeInlineItem(ctx, "pdf", "application/pdf", att.Name, raw)
}

func (s *execution) encodeInlineItem(
	ctx context.Context,
	kind, mediaType, name string,
	raw []byte,
) (materializedItem, error) {
	if len(raw) == 0 || int64(len(raw)) > contextbuilder.MaxDirectArtifactBytes {
		return materializedItem{}, newInvalidAttachmentError("inline attachment exceeds 20 MiB limit")
	}
	if kind == "pdf" {
		if _, err := s.pdfValidator.ValidatePDF(ctx, raw); err != nil {
			return materializedItem{}, err
		}
	}
	prefix := "data:" + mediaType + ";base64,"
	b64Len := base64.StdEncoding.EncodedLen(len(raw))
	encodedLen := int64(len(prefix)) + int64(b64Len)
	if encodedLen > maxTurnEncodedMediaBytes {
		return materializedItem{}, newInvalidAttachmentError("encoded attachment exceeds 40 MiB limit")
	}
	buf := make([]byte, len(prefix)+b64Len)
	copy(buf, prefix)
	base64.StdEncoding.Encode(buf[len(prefix):], raw)
	s.redactor.RegisterInlineBase64(string(buf[len(prefix):min(len(buf), len(prefix)+32)]))
	return materializedItem{
		kind:         kind,
		delivery:     "inline",
		dataURI:      string(buf),
		encodedBytes: encodedLen,
		filename:     safePDFFilename(name),
	}, nil
}

func classifyAttachmentAccessError(err error) (error, bool) {
	if errors.Is(err, durable.ErrLeaseLost) {
		return durable.ErrLeaseLost, false
	}
	if errors.Is(err, context.Canceled) {
		return err, false
	}
	var apiErr *serrors.Error
	if errors.As(err, &apiErr) {
		switch apiErr.Status {
		case http.StatusConflict:
			if apiErr.Code == "LeaseLost" {
				return durable.ErrLeaseLost, false
			}
			return newUnavailableAttachmentError("attachment access conflict"), true
		case http.StatusUnauthorized, http.StatusForbidden:
			return newForbiddenAttachmentError("attachment access denied by control plane"), false
		case http.StatusNotFound:
			return newInvalidAttachmentError(
				"attachment is unavailable or not in frozen run manifest",
			), false
		case http.StatusBadRequest:
			return newInvalidAttachmentError("attachment validation failed"), false
		default:
			return newUnavailableAttachmentError("attachment access temporarily unavailable"), true
		}
	}
	return newUnavailableAttachmentError("attachment access temporarily unavailable"), true
}

func findRunAttachmentByURI(attachments []durable.Attachment, uri string) (durable.Attachment, bool) {
	for _, a := range attachments {
		if a.ArtifactURI == uri && a.URI == uri {
			return a, true
		}
	}
	return durable.Attachment{}, false
}

func safePDFFilename(name string) string {
	clean := strings.TrimSpace(path.Base(strings.ReplaceAll(name, "\\", "/")))
	if clean == "" || clean == "." || clean == "/" {
		return defaultPDFSafeFilename
	}
	var b strings.Builder
	for _, r := range clean {
		if unicode.IsControl(r) || r == '"' || r == '\\' {
			continue
		}
		b.WriteRune(r)
		if b.Len() >= 120 {
			break
		}
	}
	res := strings.TrimSpace(b.String())
	if res == "" {
		return defaultPDFSafeFilename
	}
	if !strings.HasSuffix(strings.ToLower(res), ".pdf") {
		res += ".pdf"
	}
	return res
}

// --- SSRF-safe public PDF downloader (no proxy, no redirects, DNS/IP verified before literal dial) ---

var nonPublicIPPrefixes = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
}

func isPublicIPAddr(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() || addr.IsPrivate() || addr.IsLoopback() ||
		addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsUnspecified() || addr.IsMulticast() {
		return false
	}
	for _, prefix := range nonPublicIPPrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

func isPublicHostName(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "" || h == "localhost" || strings.HasSuffix(h, ".localhost") ||
		strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".internal") ||
		strings.HasSuffix(h, ".svc") || strings.HasSuffix(h, ".home.arpa") {
		return false
	}
	if addr, err := netip.ParseAddr(h); err == nil {
		return isPublicIPAddr(addr)
	}
	if !strings.Contains(h, ".") {
		return false
	}
	last := h[strings.LastIndexByte(h, '.')+1:]
	if last == "" {
		return false
	}
	if strings.HasPrefix(last, "0x") && len(last) > 2 {
		allHex := true
		for i := 2; i < len(last); i++ {
			c := last[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				allHex = false
				break
			}
		}
		if allHex {
			return false
		}
	}
	allDigits := true
	for i := 0; i < len(last); i++ {
		if last[i] < '0' || last[i] > '9' {
			allDigits = false
			break
		}
	}
	return !allDigits
}

func hasURLCredentials(u *url.URL) bool {
	if u == nil {
		return false
	}
	if u.User != nil {
		return true
	}
	values, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return true
	}
	var sasKeys map[string]struct{}
	for key := range values {
		key = strings.ToLower(strings.TrimSpace(key))
		if strings.HasPrefix(key, "x-amz-") || strings.HasPrefix(key, "x-goog-") ||
			strings.HasPrefix(key, "x-oss-") || strings.HasPrefix(key, "q-sign-") ||
			strings.HasSuffix(key, "_token") || strings.HasSuffix(key, "-token") ||
			strings.HasSuffix(key, "_secret") || strings.HasSuffix(key, "-secret") ||
			strings.HasSuffix(key, "_signature") || strings.HasSuffix(key, "-signature") {
			return true
		}
		switch key {
		case "googleaccessid", "awsaccesskeyid", "ossaccesskeyid", "accesskeyid",
			"q-ak", "q-key-time", "q-header-list", "q-url-param-list",
			"signature", "sig", "token", "auth", "authorization", "bearer", "jwt",
			"credential", "credentials", "api_key", "apikey", "api-key",
			"access_key", "access-key", "secret_key", "secret-key",
			"key", "secret", "password", "passwd", "pwd", "sas":
			return true
		case "sv", "se", "sp", "sr", "st":
			if sasKeys == nil {
				sasKeys = make(map[string]struct{}, 2)
			}
			sasKeys[key] = struct{}{}
			if len(sasKeys) > 1 {
				return true
			}
		}
	}
	return false
}

func isAllowedPublicPDFURL(u *url.URL, allowTestHTTP bool) bool {
	if u == nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || hasURLCredentials(u) {
		return false
	}
	if allowTestHTTP && u.Scheme == "http" {
		return true
	}
	return u.Scheme == "https" && isPublicHostName(u.Hostname())
}

// NewPublicPDFHTTPClient creates a dedicated HTTP client for fetching public
// HTTPS PDF attachments: Proxy is nil (no env proxy bypass), redirects are
// forbidden, and every DNS answer is validated before dialing literal IPs.
func NewPublicPDFHTTPClient(resolver func(context.Context, string) ([]net.IPAddr, error)) *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	if resolver == nil {
		resolver = func(ctx context.Context, host string) ([]net.IPAddr, error) {
			return net.DefaultResolver.LookupIPAddr(ctx, strings.TrimSuffix(host, ".")+".")
		}
	}
	safeDial := func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil || !isPublicHostName(host) {
			return nil, newInvalidAttachmentError("public PDF host is not allowed")
		}
		if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
			if !isPublicIPAddr(addr) {
				return nil, newInvalidAttachmentError("public PDF IP is not allowed")
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(addr.Unmap().String(), port))
		}
		ips, err := resolver(ctx, host)
		if err != nil || len(ips) == 0 {
			return nil, newUnavailableAttachmentError("failed to resolve public PDF host")
		}
		validated := make([]netip.Addr, 0, len(ips))
		for _, ip := range ips {
			addr, ok := netip.AddrFromSlice(ip.IP)
			if !ok || ip.Zone != "" || !isPublicIPAddr(addr) {
				return nil, newInvalidAttachmentError("public PDF host resolved to non-public address")
			}
			validated = append(validated, addr.Unmap())
		}
		var lastErr error
		for _, addr := range validated {
			conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(addr.String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
		}
		return nil, lastErr
	}
	return &http.Client{
		Timeout: publicPDFFetchTimeout,
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           safeDial,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
			MaxIdleConns:          8,
			IdleConnTimeout:       30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

var defaultPublicPDFClient = NewPublicPDFHTTPClient(nil)

// fetchBoundedPublicPDF downloads up to MaxDirectPDFBytes bytes. Callers must
// hold the turn's atomic attachmentMediaBudget reservation before invoking this.
func fetchBoundedPublicPDF(ctx context.Context, client *http.Client, rawURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, newInvalidAttachmentError("invalid public PDF URL")
	}
	req.Header.Set("Accept", "application/pdf")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var ae *attachmentError
		if errors.As(err, &ae) {
			return nil, ae
		}
		return nil, newUnavailableAttachmentError("failed to download public PDF")
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, newInvalidAttachmentError("public PDF redirects are not allowed")
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone ||
		resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusUnauthorized {
		return nil, newInvalidAttachmentError("public PDF URL returned non-retriable HTTP error")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, newUnavailableAttachmentError("public PDF server temporarily unavailable")
	}
	if resp.ContentLength > contextbuilder.MaxDirectPDFBytes {
		return nil, newInvalidAttachmentError("public PDF exceeds 20 MiB limit")
	}

	data, err := readBoundedBody(resp.Body, contextbuilder.MaxDirectPDFBytes)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || !bytes.HasPrefix(data, []byte("%PDF-")) {
		return nil, newInvalidAttachmentError("downloaded resource is not a valid PDF document")
	}
	return data, nil
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	var buf bytes.Buffer
	chunk := make([]byte, 32<<10)
	for {
		n, err := r.Read(chunk)
		if n > 0 {
			if int64(buf.Len()+n) > limit {
				return nil, newInvalidAttachmentError("public PDF exceeds 20 MiB limit")
			}
			buf.Write(chunk[:n])
		}
		if err == io.EOF {
			return buf.Bytes(), nil
		}
		if err != nil {
			return nil, newUnavailableAttachmentError("interrupted while reading public PDF")
		}
	}
}
