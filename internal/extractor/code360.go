package extractor

import (
	"context"
	"encoding/json"
	"time"
)

func FetchCode360Contests(ctx context.Context) ([]Contest, error) {
	body, err := fetchJSON(ctx, "GET", "https://www.naukri.com/code360/api/v4/public_section/contest_list", nil)
	if err != nil {
		return nil, err
	}

	var data struct {
		Data struct {
			Events []struct {
				Name       string  `json:"name"`
				Slug       string  `json:"slug"`
				RegEnd     float64 `json:"registration_end_time"`
				EventStart float64 `json:"event_start_time"`
				EventEnd   float64 `json:"event_end_time"`
			} `json:"events"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, err
	}

	now := float64(time.Now().Unix())
	var contests []Contest
	for _, e := range data.Data.Events {
		if e.RegEnd < now || e.Name == "" || e.Slug == "" {
			continue
		}

		url := "https://www.naukri.com/code360/contests/" + e.Slug
		contests = append(contests, Contest{
			ID:        GenerateContestID("code360", int64(e.EventStart)),
			Name:      e.Name,
			URL:       url,
			StartTime: int64(e.EventStart),
			EndTime:   int64(e.EventEnd),
			Duration:  int64(e.EventEnd - e.EventStart),
			Platform:  "code360",
		})
	}

	return contests, nil
}
