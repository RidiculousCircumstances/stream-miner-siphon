package config

import "testing"

func TestPrefetchCapacityIndependentOfWireBatch(t *testing.T) {
	c := defaults()
	c.ControlPlaneURL = "https://cp.example.com"
	c.DataPlaneURL = "https://dp.example.com"
	c.ConsumerToken = "token"
	c.FeedAlias = "feed"
	c.DestinationAlias = "sink"
	c.DownloadBatchSize = 4
	c.PrefetchCount = 64
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"count", "batch", "bytes"} {
		t.Run(invalid, func(t *testing.T) {
			bad := c
			switch invalid {
			case "count":
				bad.PrefetchCount = 65
			case "batch":
				bad.DownloadBatchSize = 33
			case "bytes":
				bad.PrefetchBytes = MaxPrefetchBytes + 1
			}
			if bad.Validate() == nil {
				t.Fatal("accepted unbounded configuration")
			}
		})
	}
}
