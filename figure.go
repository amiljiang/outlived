package outlived

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/pkg/errors"
	"google.golang.org/api/iterator"
)

// normalizeLink canonicalizes a Wikipedia page path so percent-encoded
// and unencoded variants map to the same Datastore key.
func normalizeLink(link string) string {
	link = strings.TrimSpace(link)
	link = strings.TrimPrefix(link, "./")
	link = strings.TrimPrefix(link, "/wiki/")
	if unescaped, err := url.PathUnescape(link); err == nil {
		link = unescaped
	}
	return link
}

// figureIdentity returns a deduplication key independent of Wikipedia
// URL encoding or redirect aliases.
func figureIdentity(f *Figure) string {
	return fmt.Sprintf("%s|%s|%s", strings.TrimSpace(f.Name), f.Born.YYYYMMDD(), f.Died.YYYYMMDD())
}

// Figure is a historical figure.
type Figure struct {
	// Link is the path part of the figure's Wikipedia URL.
	// This also serves as the figure's unique datastore key.
	Link string

	Name, Desc     string
	Born, Died     Date
	DaysAlive      int
	Pageviews      int
	ImgSrc, ImgAlt string

	Updated time.Time
}

func (f *Figure) YDAge() string {
	y, d := f.Died.YDSince(f.Born)

	var dstr string
	if d == 1 {
		dstr = fmt.Sprintf("%d day", d)
	} else {
		dstr = fmt.Sprintf("%d days", d)
	}

	if y == 0 {
		return dstr
	}

	var ystr string
	if y == 1 {
		ystr = fmt.Sprintf("%d year", y)
	} else {
		ystr = fmt.Sprintf("%d years", y)
	}

	return fmt.Sprintf("%s, %s", ystr, dstr)
}

func FiguresAliveFor(ctx context.Context, client *datastore.Client, days, limit int) ([]*Figure, error) {
	q := datastore.NewQuery("Figure").Filter("DaysAlive =", days).Order("-Pageviews")
	if limit > 0 {
		q = q.Limit(limit)
	}
	var figures []*Figure
	_, err := client.GetAll(ctx, q, &figures)
	return figures, errors.Wrap(err, "querying figures")
}

func FiguresAliveForAtMost(ctx context.Context, client *datastore.Client, days, limit int) ([]*Figure, error) {
	q := datastore.NewQuery("Figure").Filter("DaysAlive <=", days).Order("-DaysAlive").Order("-Pageviews")
	it := client.Run(ctx, q)
	var (
		figures []*Figure
		seen    = make(map[string]struct{})
	)
	for len(figures) < limit {
		var fig Figure
		_, err := it.Next(&fig)
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, errors.Wrap(err, "iterating")
		}
		id := figureIdentity(&fig)
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		figures = append(figures, &fig)
	}
	sort.Slice(figures, func(i, j int) bool {
		return figures[i].Pageviews > figures[j].Pageviews
	})
	return figures, nil
}

func FiguresDiedOn(ctx context.Context, client *datastore.Client, mon time.Month, day int, limit int) ([]*Figure, error) {
	q := datastore.NewQuery("Figure").Filter("Died.M =", int(mon)).Filter("Died.D =", day).Order("-Pageviews")
	it := client.Run(ctx, q)
	var (
		figures []*Figure
		seen    = make(map[string]struct{})
	)
	for limit <= 0 || len(figures) < limit {
		var fig Figure
		_, err := it.Next(&fig)
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, errors.Wrap(err, "querying figures")
		}
		id := figureIdentity(&fig)
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		figures = append(figures, &fig)
	}
	return figures, nil
}

const multiLimit = 500

func ReplaceFigures(ctx context.Context, client *datastore.Client, figures []*Figure) error {
	// Remove duplicates from figures.
	var (
		seenLinks = make(map[string]struct{})
		seenIDs   = make(map[string]struct{})
		deduped   []*Figure
	)
	for _, fig := range figures {
		fig.Link = normalizeLink(fig.Link)
		id := figureIdentity(fig)
		if _, ok := seenLinks[fig.Link]; ok {
			continue
		}
		if _, ok := seenIDs[id]; ok {
			continue
		}
		seenLinks[fig.Link] = struct{}{}
		seenIDs[id] = struct{}{}
		deduped = append(deduped, fig)
	}
	figures = deduped

	// TODO(bobg): At least in testing mode, this call to Count (apparently) never returns.
	// before, err := client.Count(ctx, allQ)
	// if err != nil {
	// 	return errors.Wrap(err, "counting figures before replace")
	// }

	keys := make([]*datastore.Key, len(figures))
	for i, fig := range figures {
		keys[i] = &datastore.Key{Kind: "Figure", Name: fig.Link}
	}
	for len(figures) > 0 {
		var (
			nextKeys []*datastore.Key
			nextFigs []*Figure
		)
		if len(figures) > multiLimit {
			keys, nextKeys = keys[:multiLimit], keys[multiLimit:]
			figures, nextFigs = figures[:multiLimit], figures[multiLimit:]
		}
		_, err := client.PutMulti(ctx, keys, figures)
		if err != nil {
			return errors.Wrap(err, "storing figures")
		}
		keys, figures = nextKeys, nextFigs
	}

	return nil
}

const stale = 30 * 24 * time.Hour

func ExpireFigures(ctx context.Context, client *datastore.Client) (int, error) {
	q := datastore.NewQuery("Figure")
	q = q.Filter("Updated <", time.Now().Add(-stale)).KeysOnly()
	keys, err := client.GetAll(ctx, q, nil)
	if err != nil {
		return 0, errors.Wrap(err, "getting stale figures")
	}

	count := 0

	for len(keys) > 0 {
		var nextKeys []*datastore.Key

		if len(keys) > multiLimit {
			keys, nextKeys = keys[:multiLimit], keys[multiLimit:]
		}
		err = client.DeleteMulti(ctx, keys)
		if err != nil {
			return count, errors.Wrap(err, "expiring figures")
		}
		count += len(keys)
		keys = nextKeys
	}
	return count, nil
}
