package membership

import (
	"cmp"
	"slices"

	"entmoot/pkg/entmoot"
)

// retiredRecord places one record of Group.history in time.
type retiredRecord struct {
	timestamp int64
	id        entmoot.RosterEntryID
}

func compareRetired(left, right retiredRecord) int {
	return cmp.Compare(left.timestamp, right.timestamp)
}

// retireLocked moves records into history, in any order. retired stays sorted
// by time, so a window is found without walking everything the group ever
// retired. A checkpoint retires what is newer than the last one did, so
// usually only the new records need sorting.
func (g *Group) retireLocked(records []Record) {
	held := len(g.retired)
	for _, rec := range records {
		if _, known := g.history[rec.ID]; !known {
			g.retired = append(g.retired, retiredRecord{rec.Timestamp, rec.ID})
		}
		g.history[rec.ID] = rec
	}
	slices.SortFunc(g.retired[held:], compareRetired)
	if held > 0 && held < len(g.retired) && compareRetired(g.retired[held-1], g.retired[held]) > 0 {
		slices.SortFunc(g.retired, compareRetired)
	}
}

// retiredBetweenLocked returns the retired records dated from first to last,
// both included.
func (g *Group) retiredBetweenLocked(first, last int64) []Record {
	from, _ := slices.BinarySearchFunc(g.retired, first, func(entry retiredRecord, at int64) int {
		return cmp.Compare(entry.timestamp, at)
	})
	var out []Record
	for _, entry := range g.retired[from:] {
		if entry.timestamp > last {
			break
		}
		out = append(out, g.history[entry.id])
	}
	return out
}
