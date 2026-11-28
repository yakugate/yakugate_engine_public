package bulk

import (
	"context"

	"github.com/yakugate/yakugate/internal/dal"
)

// ChunkRows is how many rows one keyed delete reaches at most.
const ChunkRows = 5000

// Cleanup deletes a campaign's rows of the campaign database when it has
// reached a final state (build-spec.md section 2): its prepared rows, its
// uploaded rows, its dropped rows and its jobs, in keyed chunks (WHERE
// campaign_id = ? AND seq <= ?), never LIMIT. The campaign row, its events
// and the summaries stay for good. Safe to run again.
func Cleanup(ctx context.Context, s dal.CampaignStore, id int64) error {
	last, err := s.LastSeq(ctx, id)
	if err != nil {
		return err
	}
	for upTo := int64(ChunkRows); ; upTo += ChunkRows {
		if _, err := s.DeleteRows(ctx, id, upTo); err != nil {
			return err
		}
		if upTo >= last {
			break
		}
	}
	if err := DeleteUploads(ctx, s, id); err != nil {
		return err
	}
	files, err := s.DropFiles(ctx, id)
	if err != nil {
		return err
	}
	for f, lastLine := range files {
		for upTo := int64(ChunkRows); ; upTo += ChunkRows {
			if _, err := s.DeleteDrops(ctx, id, f, upTo); err != nil {
				return err
			}
			if upTo >= lastLine {
				break
			}
		}
	}
	return s.DeleteJobs(ctx, id)
}

// DeleteUploads deletes a campaign's uploaded rows in keyed chunks (after
// prepare, and at a final state).
func DeleteUploads(ctx context.Context, s dal.CampaignStore, id int64) error {
	files, err := s.UploadFiles(ctx, id)
	if err != nil {
		return err
	}
	for f, lastLine := range files {
		for upTo := int64(ChunkRows); ; upTo += ChunkRows {
			if _, err := s.DeleteUploads(ctx, id, f, upTo); err != nil {
				return err
			}
			if upTo >= lastLine {
				break
			}
		}
	}
	return nil
}
