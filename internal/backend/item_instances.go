package backend

import (
	"context"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Library-scoped listings intentionally keep their source's content. Discover
// exact provider matches on detail so a copy outside that library can still
// contribute versions and episodes, without a whole-catalog scan.
func (a *App) discoverItemCopies(r *http.Request, primary *routeResolution, item map[string]any) bool {
	defer a.logDetailStage(r, "discovery", time.Now())
	kind, _ := item["Type"].(string)
	if kind != "Series" && kind != "Movie" && kind != "Episode" {
		return false
	}
	providers, _ := item["ProviderIds"].(map[string]any)
	terms := []string{}
	for key, value := range providers {
		if id, ok := value.(string); ok && id != "" {
			terms = append(terms, strings.ToLower(key)+"."+id)
		}
	}
	sort.Strings(terms)
	reqCtx := requestContextFrom(r.Context())
	clients := a.allowedClients(reqCtx)
	if len(clients) <= 1 {
		return false
	}
	// The caller has exactly one accessible copy. Compute the cache decisions
	// once, before starting any network work or publishing any associations.
	matches := make([][]string, len(clients))
	skip := map[string]bool{primary.ServerID: true}
	if kind == "Episode" {
		a.findInventoryCopies(r, primary.ServerID, item, clients, matches, skip)
	}
	incomplete := false
	if len(terms) > 0 {
		query := url.Values{"AnyProviderIdEquals": {strings.Join(terms, ",")}, "IncludeItemTypes": {kind}, "Recursive": {"true"}, "Fields": {"ProviderIds"}, "Limit": {"100"}}
		// A conclusive earlier search for the same provider terms on the same
		// peer view is reused instead of repeating the lookup on every detail
		// read; a peer that answered the query with 400/404 is suppressed as a
		// whole for the negative-evidence lifetime.
		now := time.Now()
		for i, client := range clients {
			if skip[client.ID] {
				continue
			}
			// Claim the peer before searching so concurrent detail reads do
			// not all pay the same first rejection; the claim is overwritten
			// with the 5-minute suppression on 400/404, released otherwise.
			if !a.seriesMetadata.claimDiscovery(itemCopyPeerNotFoundKey(a, client), now) {
				skip[client.ID] = true
				incomplete = true
				continue
			}
			if evidence, found := a.seriesMetadata.lookupDiscovery(itemCopyDiscoveryKey(a, kind, terms, primary.ServerID, client), now); found && evidence.Complete {
				a.seriesMetadata.deleteDiscovery(itemCopyPeerNotFoundKey(a, client))
				skip[client.ID] = true
				if evidence.HasCopy && evidence.CopyOriginalID != "" {
					matches[i] = append(matches[i], evidence.CopyOriginalID)
				}
			}
		}
		preSearch := make([]int, len(clients))
		for i := range clients {
			preSearch[i] = len(matches[i])
		}
		var outcomes []itemCopySearchOutcome
		incomplete = a.searchItemCopies(r, clients, skip, matches, query, providers, &outcomes) || incomplete
		for i, client := range clients {
			if i >= len(outcomes) {
				break
			}
			switch {
			case outcomes[i].notFound:
				a.seriesMetadata.storeDiscoveryWithTTL(itemCopyPeerNotFoundKey(a, client),
					seriesDiscoveryEvidence{Reason: seriesResolutionReasonUpstream, CompletedAt: now},
					seriesDiscoveryEvidenceNegativeTTL, now)
			case outcomes[i].conclusive:
				a.seriesMetadata.deleteDiscovery(itemCopyPeerNotFoundKey(a, client))
				evidence := seriesDiscoveryEvidence{Complete: true, Reason: seriesDiscoveryReasonOK, CompletedAt: now}
				if len(matches[i]) > preSearch[i] {
					evidence.HasCopy = true
					evidence.CopyOriginalID = matches[i][preSearch[i]]
				}
				a.seriesMetadata.storeDiscovery(itemCopyDiscoveryKey(a, kind, terms, primary.ServerID, client), evidence, now)
			}
		}
	}

	// Commit in allowedClients order, regardless of cache hits or HTTP order,
	// as one write unit.
	batch := a.IDStore.beginWriteBatch()
	for i, ids := range matches {
		seen := make(map[string]bool, len(ids))
		for _, id := range ids {
			if seen[id] {
				continue
			}
			seen[id] = true
			batch.AssociateAdditionalInstance(r.PathValue("itemId"), id, clients[i].ID)
		}
	}
	if err := batch.commit(); err != nil {
		incomplete = true
	}
	return incomplete
}

func (a *App) findInventoryCopies(r *http.Request, serverID string, item map[string]any, clients []*UpstreamClient, matches [][]string, skip map[string]bool) {
	seriesID := itemText(item, "SeriesId")
	if seriesID == "" {
		return
	}
	resolver := newSeriesIdentityResolver(a, r.Context(), requestContextFrom(r.Context()), nil)
	target := &seriesIdentityMember{
		key:       seriesIdentityKey{serverID: serverID, originalID: seriesID},
		virtualID: a.IDStore.GetOrCreateVirtualID(seriesID, serverID),
	}
	family, _ := resolver.discoveryFamily(target)
	digest := seriesDiscoveryFamilyDigest(family)
	series := make(map[string][]string)
	for _, member := range family {
		series[member.serverID] = append(series[member.serverID], member.originalID)
	}
	season := episodeInventoryCoordinate(item, "ParentIndexNumber")
	episode := episodeInventoryCoordinate(item, "IndexNumber")
	for i, client := range clients {
		if skip[client.ID] {
			continue
		}
		copies := series[client.ID]
		if len(copies) == 0 {
			evidence, found := resolver.discoveryEvidence(digest, client)
			if !found || !evidence.Complete {
				continue
			}
			if !evidence.HasCopy {
				skip[client.ID] = true
				continue
			}
			copies = []string{evidence.CopyOriginalID}
		}
		if a.EpisodeInventory == nil || season < 0 || episode < 0 {
			continue
		}
		view, err := episodeInventoryViewHash(client)
		if err != nil {
			continue
		}
		// Use the same coordinate as collectShowEpisodes. A missing entry
		// (even on a fresh source) is not proof of absence.
		complete := true
		for _, id := range copies {
			key := episodeInventoryKey{ServerID: client.ID, SeriesOriginalID: id, ViewHash: view}
			ids := a.EpisodeInventory.freshEpisodeIDs(key, season, episode)
			if len(ids) == 0 {
				complete = false
			}
			matches[i] = append(matches[i], ids...)
		}
		skip[client.ID] = complete
	}
}

// itemCopySearchOutcome is the per-peer conclusion of one provider-id copy
// search: conclusive searches may be cached, a 400/404 suppresses the peer.
type itemCopySearchOutcome struct {
	conclusive bool
	notFound   bool
}

func itemCopyDiscoveryKey(a *App, kind string, terms []string, primaryServerID string, peer *UpstreamClient) string {
	return "item-copy-discovery\x00" + episodeInventoryDigest([]string{kind, strings.Join(terms, ","), primaryServerID, peer.ID, seriesIdentityViewDigest(a, peer)})
}

// itemCopyPeerNotFoundKey matches the series resolver's peer suppression key,
// so a peer that rejects one provider-id query shape is not retried by the other.
func itemCopyPeerNotFoundKey(a *App, peer *UpstreamClient) string {
	return "discovery-peer-not-found\x00" + peer.ID + "\x00" + seriesIdentityViewDigest(a, peer)
}

func (a *App) searchItemCopies(r *http.Request, clients []*UpstreamClient, skip map[string]bool, matches [][]string, query url.Values, providers map[string]any, outcomes *[]itemCopySearchOutcome) bool {
	*outcomes = make([]itemCopySearchOutcome, len(clients))
	timeouts := a.ConfigStore.Snapshot().Timeouts
	global := time.Duration(timeouts.Global) * time.Millisecond
	if global <= 0 {
		global = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), global)
	defer cancel()
	perServer := global
	if timeouts.API > 0 {
		perServer = min(perServer, time.Duration(timeouts.API)*time.Millisecond)
	}
	// For ordinary reads the search grace period bounds each speculative
	// lookup. An explicit source selection keeps the full API/global budget.
	if timeouts.SearchGracePeriod > 0 && queryValue(r.URL.Query(), waitAllSourcesParam) != "1" {
		perServer = min(perServer, time.Duration(timeouts.SearchGracePeriod)*time.Millisecond)
	}
	jobs := make(chan int, len(clients))
	for i, client := range clients {
		if !skip[client.ID] {
			jobs <- i
		}
	}
	close(jobs)
	var incomplete atomic.Bool
	var workers sync.WaitGroup
	kind := query.Get("IncludeItemTypes")
	for range min(a.limits().shows, len(jobs)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					incomplete.Store(true)
					return
				}
				client := clients[i]
				searchCtx, stop := context.WithTimeout(ctx, perServer)
				payload, err := client.RequestJSON(searchCtx, requestContextFrom(r.Context()), a.Identity, http.MethodGet,
					"/Users/"+client.clientUserID()+"/Items", cloneValues(query), nil)
				stop()
				if err != nil {
					incomplete.Store(true)
					if resp, ok := asUpstreamResponseError(err); ok && providerIDQueryRejected(resp.StatusCode) {
						(*outcomes)[i].notFound = true
					}
					continue
				}
				// A full page may hide further copies, so only a short page is
				// a conclusive answer worth caching.
				(*outcomes)[i].conclusive = len(asItems(payload)) < 100
				if block, ok := payload.(map[string]any); ok && payloadMarksIncomplete(block) {
					incomplete.Store(true)
					(*outcomes)[i].conclusive = false
				}
				for _, candidate := range asItems(payload) {
					if candidate["Type"] != kind || !matchingProvider(providers, candidate) {
						continue
					}
					if id, _ := candidate["Id"].(string); id != "" {
						matches[i] = append(matches[i], id)
					}
				}
			}
		}()
	}
	workers.Wait()
	return incomplete.Load()
}

func matchingProvider(providers map[string]any, candidate map[string]any) bool {
	other, _ := candidate["ProviderIds"].(map[string]any)
	for key, value := range providers {
		id, ok := value.(string)
		if !ok || id == "" {
			continue
		}
		for otherKey, otherValue := range other {
			if strings.EqualFold(key, otherKey) && id == otherValue {
				return true
			}
		}
	}
	return false
}
