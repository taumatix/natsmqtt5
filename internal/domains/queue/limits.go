package queue

import (
	"time"
)

// maxEmptyFetches is how many empty fetches in a row, with messages still
// pending, a read of the queue stream takes before it gives up as failed.
const maxEmptyFetches = 20

// firstSeqReadTimeout bounds one try at reading where a catch-up starts: a
// request sent as the connection dropped again is never answered.
const firstSeqReadTimeout = 3 * time.Second
