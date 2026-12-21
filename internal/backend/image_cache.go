package backend

import (
	"container/list"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// In-memory poster cache. Upstream image fetches cross a high-RTT tunnel and
// the web client asks for dozens of posters per screen; without a cache every
// scroll (and every repeat view, since authenticated responses were no-store)
// paid a full upstream round trip per poster. Entries are keyed by the
// concrete upstream copy plus the sizing query, so a cached poster is only
// ever served for the exact representation that was fetched. Concurrent
// requests for the same poster share one upstream fetch (singleflight).
const (
	imageCacheMaxBytes   = 64 << 20
	imageCacheMaxEntry   = 2 << 20
	imageCacheTTL        = time.Hour
	imageCacheMaxEntries = 4096
)

type imageCacheEntry struct {
	key         string
	body        []byte
	contentType string
	etag        string
	lastMod     string
	expiresAt   time.Time
}

type imageFlight struct {
	done  chan struct{}
	entry *imageCacheEntry
}

type imageCache struct {
	mu      sync.Mutex
	entries map[string]*list.Element
	order   *list.List // front = most recent
	bytes   int64
	flights map[string]*imageFlight
}

var sharedImageCache = &imageCache{
	entries: make(map[string]*list.Element),
	order:   list.New(),
	flights: make(map[string]*imageFlight),
}

func (c *imageCache) get(key string) *imageCacheEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return nil
	}
	entry := el.Value.(*imageCacheEntry)
	if time.Now().After(entry.expiresAt) {
		c.removeLocked(el)
		return nil
	}
	c.order.MoveToFront(el)
	return entry
}

func (c *imageCache) removeLocked(el *list.Element) {
	entry := el.Value.(*imageCacheEntry)
	delete(c.entries, entry.key)
	c.order.Remove(el)
	c.bytes -= int64(len(entry.body))
}

func (c *imageCache) put(entry *imageCacheEntry) {
	if len(entry.body) == 0 || len(entry.body) > imageCacheMaxEntry {
		return
	}
	entry.expiresAt = time.Now().Add(imageCacheTTL)
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[entry.key]; ok {
		c.removeLocked(el)
	}
	el := c.order.PushFront(entry)
	c.entries[entry.key] = el
	c.bytes += int64(len(entry.body))
	for (c.bytes > imageCacheMaxBytes || c.order.Len() > imageCacheMaxEntries) && c.order.Len() > 0 {
		c.removeLocked(c.order.Back())
	}
}

// claim returns a flight the caller must complete, or waits for an in-flight
// fetch of the same key and returns its entry (nil if that fetch failed).
func (c *imageCache) claim(key string) (flight *imageFlight, leader bool, cached *imageCacheEntry) {
	if entry := c.get(key); entry != nil {
		return nil, false, entry
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.flights[key]; ok {
		return existing, false, nil
	}
	flight = &imageFlight{done: make(chan struct{})}
	c.flights[key] = flight
	return flight, true, nil
}

func (c *imageCache) complete(key string, flight *imageFlight, entry *imageCacheEntry) {
	if entry != nil {
		c.put(entry)
	}
	c.mu.Lock()
	flight.entry = entry
	delete(c.flights, key)
	close(flight.done)
	c.mu.Unlock()
}

func serveCachedImage(w http.ResponseWriter, entry *imageCacheEntry, cacheControl string, withValidators bool) {
	if entry.contentType != "" {
		w.Header().Set("Content-Type", entry.contentType)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(entry.body)))
	w.Header().Set("Cache-Control", cacheControl)
	if withValidators {
		if entry.etag != "" {
			w.Header().Set("ETag", entry.etag)
		}
		if entry.lastMod != "" {
			w.Header().Set("Last-Modified", entry.lastMod)
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(entry.body)
}
