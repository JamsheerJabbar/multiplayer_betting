/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package game

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/noctarius/timescaledb-event-streamer/internal/simulate"
	"github.com/noctarius/timescaledb-event-streamer/spi/schema"
)

//go:embed catalog.json
var catalogJSON []byte

// Counts is how many change events each table has published.
type Counts struct {
	Users       int `json:"users"`
	Games       int `json:"games"`
	Leaderboard int `json:"leaderboard"`
}

// View is the current room, built from the committed rows.
type View struct {
	Users       []UserRow  `json:"users"`
	Game        GameRow    `json:"game"`
	Leaderboard []BoardRow `json:"leaderboard"`
	Goals       []GoalMark `json:"goals"`
	LastEvent   string     `json:"lastEvent"`
	Counts      Counts     `json:"counts"`
}

// UserRow is one seated player.
type UserRow struct {
	ID    int64  `json:"id"`
	Name  string `json:"name"`
	Pick  string `json:"pick"`
	Stake int64  `json:"stake"`
}

// GameRow is the match clock and score.
type GameRow struct {
	Home      string `json:"home"`
	Away      string `json:"away"`
	Minute    int64  `json:"minute"`
	HomeScore int64  `json:"homeScore"`
	AwayScore int64  `json:"awayScore"`
	Status    string `json:"status"`
}

// BoardRow is one leaderboard line.
type BoardRow struct {
	UserID int64  `json:"userId"`
	Name   string `json:"name"`
	Pick   string `json:"pick"`
	Stake  int64  `json:"stake"`
	Profit int64  `json:"profit"`
	Rank   int64  `json:"rank"`
	Locked bool   `json:"locked"`
}

// GoalMark is a score change already committed.
type GoalMark struct {
	Minute int64  `json:"minute"`
	Score  string `json:"score"`
	Side   string `json:"side"`
}

// Room runs the three schema simulators and keeps their committed state.
type Room struct {
	sim *simulate.Simulator

	mu         sync.Mutex
	minute     int64
	counts     Counts
	goals      []GoalMark
	lastEvent  string
	projecting bool
	listeners  []chan View
}

// Open loads the catalog, writes the roster and the opening score, and ranks the board.
func Open() (*Room, error) {
	catalog, err := simulate.LoadCatalog(bytes.NewReader(catalogJSON))
	if err != nil {
		return nil, err
	}
	sim, err := simulate.New(catalog)
	if err != nil {
		return nil, err
	}
	room := &Room{sim: sim}
	sim.Subscribe(room.onEvent)
	if err := room.seed(); err != nil {
		return nil, err
	}
	return room, nil
}

// Tick commits one match minute. A minute that has already been committed is ignored.
func (r *Room) Tick(minute int64) error {
	if minute < 1 || minute > MatchMinutes {
		return fmt.Errorf("minute %d is outside the match", minute)
	}
	r.mu.Lock()
	current := r.minute
	r.mu.Unlock()
	if minute <= current {
		return nil
	}
	home, away := scoreAt(minute)
	status := "live"
	if minute == MatchMinutes {
		status = "fulltime"
	}
	_, err := r.sim.Commit([]simulate.Mutation{{
		Op:    "update",
		Table: "games",
		Key:   map[string]any{"id": int64(1)},
		After: map[string]any{
			"minute":     minute,
			"home_score": home,
			"away_score": away,
			"status":     status,
		},
	}})
	return err
}

// Run plays the match, one committed minute per pace interval.
func (r *Room) Run(ctx context.Context, pace time.Duration) {
	if pace <= 0 {
		pace = time.Second
	}
	ticker := time.NewTicker(pace)
	defer ticker.Stop()
	for minute := int64(1); minute <= MatchMinutes; minute++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.Tick(minute); err != nil {
				return
			}
		}
	}
}

// Snapshot reads the committed rows.
func (r *Room) Snapshot() (View, error) {
	users, err := r.sim.Rows("public", "users")
	if err != nil {
		return View{}, err
	}
	games, err := r.sim.Rows("public", "games")
	if err != nil {
		return View{}, err
	}
	board, err := r.sim.Rows("public", "leaderboard")
	if err != nil {
		return View{}, err
	}
	view := View{
		Users:       make([]UserRow, 0, len(users)),
		Leaderboard: make([]BoardRow, 0, len(board)),
	}
	for _, row := range users {
		view.Users = append(view.Users, UserRow{
			ID:    intOf(row["id"]),
			Name:  strOf(row["name"]),
			Pick:  strOf(row["pick"]),
			Stake: intOf(row["stake"]),
		})
	}
	sort.Slice(view.Users, func(i, j int) bool { return view.Users[i].ID < view.Users[j].ID })
	if len(games) > 0 {
		row := games[0]
		view.Game = GameRow{
			Home:      strOf(row["home"]),
			Away:      strOf(row["away"]),
			Minute:    intOf(row["minute"]),
			HomeScore: intOf(row["home_score"]),
			AwayScore: intOf(row["away_score"]),
			Status:    strOf(row["status"]),
		}
	}
	for _, row := range board {
		view.Leaderboard = append(view.Leaderboard, BoardRow{
			UserID: intOf(row["user_id"]),
			Name:   strOf(row["name"]),
			Pick:   strOf(row["pick"]),
			Stake:  intOf(row["stake"]),
			Profit: intOf(row["profit"]),
			Rank:   intOf(row["rank"]),
			Locked: boolOf(row["locked"]),
		})
	}
	sort.Slice(view.Leaderboard, func(i, j int) bool {
		if view.Leaderboard[i].Rank == view.Leaderboard[j].Rank {
			return view.Leaderboard[i].UserID < view.Leaderboard[j].UserID
		}
		return view.Leaderboard[i].Rank < view.Leaderboard[j].Rank
	})
	r.mu.Lock()
	view.Goals = append([]GoalMark(nil), r.goals...)
	view.LastEvent = r.lastEvent
	view.Counts = r.counts
	r.mu.Unlock()
	return view, nil
}

// Counts returns change events published so far and clears the counters.
func (r *Room) TakeCounts() Counts {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := r.counts
	r.counts = Counts{}
	return counts
}

func (r *Room) seed() error {
	users := make([]simulate.Mutation, 0, len(Seats))
	for _, seat := range Seats {
		users = append(users, simulate.Mutation{
			Op:    "insert",
			Table: "users",
			After: map[string]any{
				"id": seat.ID, "name": seat.Name, "pick": seat.Pick, "stake": seat.Stake,
			},
		})
	}
	if _, err := r.sim.Commit(users); err != nil {
		return err
	}
	if _, err := r.sim.Commit([]simulate.Mutation{{
		Op:    "insert",
		Table: "games",
		After: map[string]any{
			"id": int64(1), "home": HomeSide, "away": AwaySide,
			"minute": int64(0), "home_score": int64(0), "away_score": int64(0),
			"status": "prematch",
		},
	}}); err != nil {
		return err
	}
	return r.writeBoard(0, 0, false)
}

func (r *Room) onEvent(event simulate.Event) {
	payload := event.Payload()
	source, _ := payload[schema.FieldNameSource].(schema.Struct)
	table := strOf(source[schema.FieldNameTable])
	op := strOf(payload[schema.FieldNameOperation])
	after, _ := payload[schema.FieldNameAfter].(schema.Struct)
	before, _ := payload[schema.FieldNameBefore].(schema.Struct)

	r.mu.Lock()
	switch table {
	case "users":
		r.counts.Users++
	case "games":
		r.counts.Games++
		r.minute = intOf(after["minute"])
	case "leaderboard":
		r.counts.Leaderboard++
	}
	r.lastEvent = fmt.Sprintf("%s %s", table, op)
	project := !r.projecting && table == "games" && boardRelevant(before, after)
	if project {
		r.projecting = true
	}
	r.mu.Unlock()

	if project {
		home := intOf(after["home_score"])
		away := intOf(after["away_score"])
		locked := strOf(after["status"]) == "fulltime"
		_ = r.writeBoard(home, away, locked)
		if scoreChanged(before, after) {
			side := HomeSide
			if away > intOf(before["away_score"]) {
				side = AwaySide
			}
			r.mu.Lock()
			r.goals = append(r.goals, GoalMark{
				Minute: intOf(after["minute"]),
				Score:  fmt.Sprintf("%d–%d", home, away),
				Side:   side,
			})
			r.mu.Unlock()
		}
		r.mu.Lock()
		r.projecting = false
		r.mu.Unlock()
	}
	if table == "games" || table == "leaderboard" || table == "users" {
		r.broadcast()
	}
}

func (r *Room) writeBoard(home, away int64, locked bool) error {
	type line struct {
		seat   Seat
		profit int64
	}
	lines := make([]line, len(Seats))
	for i, seat := range Seats {
		lines[i] = line{seat: seat, profit: profitOf(seat.Pick, seat.Stake, home, away)}
	}
	sort.Slice(lines, func(i, j int) bool {
		if lines[i].profit == lines[j].profit {
			return lines[i].seat.ID < lines[j].seat.ID
		}
		return lines[i].profit > lines[j].profit
	})
	changes := make([]simulate.Mutation, len(lines))
	for i, line := range lines {
		rank := int64(i + 1)
		after := map[string]any{
			"user_id": line.seat.ID,
			"name":    line.seat.Name,
			"pick":    line.seat.Pick,
			"stake":   line.seat.Stake,
			"profit":  line.profit,
			"rank":    rank,
			"locked":  locked,
		}
		op := "update"
		if r.boardMissing() {
			op = "insert"
			after["id"] = line.seat.ID
		}
		changes[i] = simulate.Mutation{
			Op:    op,
			Table: "leaderboard",
			Key:   map[string]any{"id": line.seat.ID},
			After: after,
		}
	}
	_, err := r.sim.Commit(changes)
	return err
}

func (r *Room) boardMissing() bool {
	rows, err := r.sim.Rows("public", "leaderboard")
	return err != nil || len(rows) == 0
}

func boardRelevant(before, after schema.Struct) bool {
	if before == nil || after == nil {
		return false
	}
	if scoreChanged(before, after) {
		return true
	}
	return strOf(after["status"]) == "fulltime" && strOf(before["status"]) != "fulltime"
}

func scoreChanged(before, after schema.Struct) bool {
	if before == nil || after == nil {
		return false
	}
	return intOf(after["home_score"]) != intOf(before["home_score"]) ||
		intOf(after["away_score"]) != intOf(before["away_score"])
}

func (r *Room) broadcast() {
	view, err := r.Snapshot()
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, listener := range r.listeners {
		select {
		case listener <- view:
		default:
		}
	}
}

func (r *Room) listen() (View, <-chan View, func()) {
	ch := make(chan View, 1)
	view, _ := r.Snapshot()
	r.mu.Lock()
	r.listeners = append(r.listeners, ch)
	r.mu.Unlock()
	return view, ch, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		for i, listener := range r.listeners {
			if listener == ch {
				r.listeners = append(r.listeners[:i], r.listeners[i+1:]...)
				return
			}
		}
	}
}

func intOf(value any) int64 {
	switch number := value.(type) {
	case int64:
		return number
	case int:
		return int64(number)
	case float64:
		return int64(number)
	default:
		return 0
	}
}

func strOf(value any) string {
	text, _ := value.(string)
	return text
}

func boolOf(value any) bool {
	flag, _ := value.(bool)
	return flag
}
