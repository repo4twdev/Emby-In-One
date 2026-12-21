package backend

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// catalogBrowseBuild collects one listing from the upstreams and returns the
// merged, parental-filtered, locally filtered and sorted member set together
// with the existing incomplete flag. It is only called when a new round has to
// be built; a page of an existing round never rebuilds anything.
//
// When the build cannot produce a member set at all it must have written its
// own error response and return ok=false, so a failed build is never published
// as an empty round.
type catalogBrowseBuild func() (items []map[string]any, incomplete bool, ok bool)

// catalogBrowseListing is one paged listing request.
type catalogBrowseListing struct {
	// Path identifies the route in the query digest (e.g. "/Users/{user}/Items").
	Path string
	// Query is the request query the candidate scan was prepared from: the round
	// id is already removed, and a handler that answers a locally-computed
	// user-state filter has also stripped that predicate so the shared upstream
	// account cannot narrow the candidate set.
	Query url.Values
	// Identity is the client's original semantic query captured before such a
	// rewrite. Locally answered predicates (IsPlayed, IsUnplayed, ...) are part
	// of the listing identity even though the scan query no longer carries them:
	// IsPlayed and IsUnplayed describe opposite lists, so they must never share
	// a frozen round just because their scan queries became identical. A nil
	// value means Query was never rewritten and is itself the identity.
	Identity url.Values
	// RoundID is the id the client sent, if any.
	RoundID string
	// Start and Limit are the client's page window, captured before the handler
	// rewrites the query for scanning.
	Start int
	Limit int
	// ViewServers names the servers whose upstream account identity the frozen
	// members depend on. An empty list means every server this request may use
	// (the root listings, which read all of them).
	ViewServers []string
	// RelatedIDs are the parent IDs whose physical identity defines this listing.
	RelatedIDs []string
	// Build is the fresh-round collector.
	Build catalogBrowseBuild
}

// serveCatalogBrowseListing answers one page of a frozen browse round.
//
// It returns true when the response has been written (including every
// catalog-browse error), and false when the caller must fall back to its own
// path because rounds are unavailable for this request (no authenticated owner
// context, which keeps anonymous and minimal test apps on the legacy path).
func (a *App) serveCatalogBrowseListing(w http.ResponseWriter, r *http.Request, listing catalogBrowseListing) bool {
	reqCtx := requestContextFrom(r.Context())
	if reqCtx == nil || reqCtx.ProxyUser == nil {
		return false
	}
	identity := listing.Identity
	if identity == nil {
		identity = listing.Query
	}
	request := a.catalogBrowseRequest(reqCtx, listing.Path, identity, listing.ViewServers)
	if len(listing.RelatedIDs) > 0 {
		request.Alias = func(members []string) string {
			return a.browseAliasFamilyDigest(append(members, listing.RelatedIDs...))
		}
	}
	if request.Owner == "" || request.Query == "" {
		return false
	}
	start, limit := listing.Start, listing.Limit
	// Segmented listing timing: which path answered (frozen round, implicit
	// continuation, merged follower, fresh build) and how long the build
	// itself took, so a slow page can be attributed without guessing.
	listingStart := time.Now()
	var slotWaitMs, putMs, lookupMs int64
	var viewTiming catalogBrowseViewTiming
	logListing := func(mode string, buildMs int64, total int) {
		if a.Logger != nil {
			a.Logger.Infof("listing path=%s start=%d limit=%d mode=%s wait_ms=%d build_ms=%d put_ms=%d lookup_ms=%d sanitize_ms=%d persist_ms=%d encode_ms=%d write_ms=%d total_ms=%d members=%d",
				listing.Path, start, limit, mode, slotWaitMs, buildMs, putMs, lookupMs,
				viewTiming.sanitizeMs, viewTiming.persistMs, viewTiming.encodeMs, viewTiming.writeMs,
				time.Since(listingStart).Milliseconds(), total)
		}
	}

	// A client that presents a round must be answered from that round or not at
	// all: falling back to a fresh page would move members under the reader.
	if listing.RoundID != "" {
		view, status := a.catalogBrowse.Lookup(listing.RoundID, request, start, limit)
		if status != catalogBrowseOK {
			logListing("round-"+catalogBrowseErrorKind(status), 0, 0)
			writeCatalogBrowseError(w, status)
			return true
		}
		viewTiming = a.writeCatalogBrowseView(w, r, view)
		logListing("round", 0, view.Total)
		return true
	}

	// Non-zero offsets continue the active implicit round.
	if start > 0 {
		view, status := a.catalogBrowse.LookupImplicit(request, start, limit)
		if status != catalogBrowseOK {
			logListing("implicit-"+catalogBrowseErrorKind(status), 0, 0)
			writeCatalogBrowseError(w, status)
		} else {
			viewTiming = a.writeCatalogBrowseView(w, r, view)
			logListing("implicit", 0, view.Total)
		}
		return true
	}

	if listing.Build == nil {
		return false
	}
	// A first page that repeats within a short window (the web client's
	// virtual list re-issues start=0 while scrolling, and home rows refetch
	// on every navigation) reuses the round built seconds ago instead of
	// queueing for a build slot to collect the identical listing again.
	// Measured 2026-12-21: builds took 200-700ms but first pages waited
	// 7-12s in total, almost all of it slot queueing behind other
	// first-page builds. Only complete rounds are reused; see
	// LookupImplicitFresh.
	if view, status := a.catalogBrowse.LookupImplicitFresh(request, start, limit, catalogBrowseFirstPageReuse); status == catalogBrowseOK {
		viewTiming = a.writeCatalogBrowseView(w, r, view)
		logListing("build-reused", 0, view.Total)
		return true
	}
	// A first page (no round id, offset 0) is a new round: every request starts
	// one, which is exactly how an explicit refresh is expressed. Two concurrent
	// creations of the *same* identity must not collect the listing twice, so the
	// store merges them into one in-flight build and lets the others wait for its
	// round; build concurrency itself is capped and a bounded wait that expires is
	// a retryable refusal rather than an unbounded queue (review C-03).
	buildKey := catalogBrowseBuildKey(request)
	beginStart := time.Now()
	flight, complete, leader, refused := a.catalogBrowse.beginBuild(r.Context(), buildKey)
	slotWaitMs = time.Since(beginStart).Milliseconds()
	if refused {
		logListing("build-slot-refused", 0, 0)
		a.writeCatalogBrowseBusy(w, "slot-refused")
		return true
	}
	if !leader {
		roundID, built := a.catalogBrowse.awaitBuild(r.Context(), flight)
		if !built {
			logListing("build-follower-failed", 0, 0)
			a.writeCatalogBrowseBusy(w, "follower-failed")
			return true
		}
		view, status := a.catalogBrowse.Lookup(roundID, request, start, limit)
		if status != catalogBrowseOK {
			logListing("build-follower-"+catalogBrowseErrorKind(status), 0, 0)
			writeCatalogBrowseError(w, status)
			return true
		}
		viewTiming = a.writeCatalogBrowseView(w, r, view)
		logListing("build-follower", 0, view.Total)
		return true
	}
	defer complete("")
	// A round is read only by its owner, but a restricted user's page must not
	// carry the shared account's personal values: the block is emptied here and
	// rebuilt from this user's local record on every served page.
	stripPersonal := a.responsePrivacyMode(r) != privacyPassThrough
	var snapshot *catalogBrowseSnapshot
	var err error
	buildStart := time.Now()
	var buildMs int64
	for attempt := 0; attempt < 2; attempt++ {
		if requestAbandoned(r.Context()) {
			return true
		}
		if len(listing.RelatedIDs) == 0 {
			request.recordBuildAliasGeneration()
		} else {
			parents := a.browseAliasFamilyDigest(listing.RelatedIDs)
			request.BuildParentsCurrent = func() bool { return a.browseAliasFamilyDigest(listing.RelatedIDs) == parents }
		}
		items, incomplete, ok := listing.Build()
		buildMs = time.Since(buildStart).Milliseconds()
		if !ok || requestAbandoned(r.Context()) {
			logListing("build-failed", buildMs, 0)
			return true
		}
		putStart := time.Now()
		snapshot, err = a.catalogBrowse.Put(request, freezeBrowseItems(items, stripPersonal), incomplete, "")
		putMs = time.Since(putStart).Milliseconds()
		if err != errCatalogBrowseBuildChanged || r.Context().Err() != nil {
			break
		}
		// A scan can discover a new alias itself. Retry once against the new
		// generation so normal discovery does not refuse the first page.
		w.Header().Del("X-EIO-Results-Incomplete")
	}
	if err != nil {
		complete("")
		if errors.Is(err, errCatalogBrowseBuildChanged) {
			a.writeCatalogBrowseBusy(w, "build-changed")
			return true
		}
		if a.Logger != nil && a.noticeThrottle.allow("catalog-browse-capacity") {
			a.Logger.Warnf("catalog-browse-capacity: no frozen round could be stored; clients will retry (stats: %+v)", a.catalogBrowse.Stats())
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"kind":            "catalog-browse-capacity",
			"message":         "当前列表无法建立固定浏览轮次，请稍后重试",
			"retryable":       true,
			"restartRequired": false,
		})
		return true
	}
	complete(snapshot.id)
	lookupStart := time.Now()
	view, status := a.catalogBrowse.Lookup(snapshot.id, request, start, limit)
	lookupMs = time.Since(lookupStart).Milliseconds()
	if status != catalogBrowseOK {
		logListing("build-"+catalogBrowseErrorKind(status), buildMs, 0)
		writeCatalogBrowseError(w, status)
		return true
	}
	viewTiming = a.writeCatalogBrowseView(w, r, view)
	logListing("build", buildMs, view.Total)
	return true
}

// writeCatalogBrowseView writes one frozen page after re-applying the current
// user's personal state. The overlay is the only personal stage left: the round
// itself holds no UserData.
// catalogBrowseViewTiming splits the post-build page write so a slow listing
// can be attributed: privacy overlay, mapping persistence, JSON encoding, or
// the socket write to the client.
type catalogBrowseViewTiming struct {
	sanitizeMs int64
	persistMs  int64
	encodeMs   int64
	writeMs    int64
}

func (a *App) writeCatalogBrowseView(w http.ResponseWriter, r *http.Request, view catalogBrowseView) catalogBrowseViewTiming {
	var timing catalogBrowseViewTiming
	stage := time.Now()
	if !a.strictSanitizedUserDataItems(w, r, view.Items) {
		timing.sanitizeMs = time.Since(stage).Milliseconds()
		return timing
	}
	// A frozen page is a generic list exit too: its members are upstream DTOs, so
	// a restricted viewer must not receive an upstream Path/DirectStreamUrl that a
	// dedicated handler would have removed (review F-03).
	a.sanitizeRestrictedItemMedia(r, view.Items)
	timing.sanitizeMs = time.Since(stage).Milliseconds()
	stage = time.Now()
	if !a.persistPageOrUnavailable(w, view.Items) {
		timing.persistMs = time.Since(stage).Milliseconds()
		return timing
	}
	timing.persistMs = time.Since(stage).Milliseconds()
	stage = time.Now()
	payload := writeCatalogBrowsePage(w, view)
	body, err := json.Marshal(payload)
	timing.encodeMs = time.Since(stage).Milliseconds()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"message": "encode listing"})
		return timing
	}
	stage = time.Now()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	timing.writeMs = time.Since(stage).Milliseconds()
	return timing
}

// serveItemsListing answers one listing request from a frozen browse round when
// rounds are available for this request, and otherwise from the historical
// build-then-paginate path (an app without an authenticated owner context, e.g.
// a minimal test app, keeps exactly the previous behaviour).
func (a *App) serveItemsListing(w http.ResponseWriter, r *http.Request, listing catalogBrowseListing) {
	if a.serveCatalogBrowseListing(w, r, listing) {
		return
	}
	// A client that presents a round cannot be silently answered by a fresh
	// page: that would move members under the reader. The only reason the round
	// path declined is that this request has no authenticated owner/query
	// identity (anonymous or minimal test apps), so a presented round is
	// unverifiable here and must be refused rather than reinterpreted.
	if listing.RoundID != "" {
		writeCatalogBrowseError(w, catalogBrowseRequired)
		return
	}
	if requestAbandoned(r.Context()) {
		return
	}
	items, incomplete, ok := listing.Build()
	if !ok || requestAbandoned(r.Context()) {
		return
	}
	if !a.strictSanitizedUserDataItems(w, r, items) {
		return
	}
	a.sanitizeRestrictedItemMedia(r, items)
	payload := paginateItems(items, listing.Query)
	if incomplete {
		markIncompleteResults(w, payload)
	}
	if !a.persistPageOrUnavailable(w, payload) {
		return
	}
	writeJSON(w, http.StatusOK, payload)
}
