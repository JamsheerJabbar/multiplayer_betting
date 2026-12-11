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

// A match minute is one clock commit. Ninety of them make a match.
// Users are written once, when the room opens.
// Goals are sparse: three across the ninety minutes.
// The leaderboard is written when a goal or the final whistle changes it.
const (
	MatchMinutes = 90
	HomeSide     = "Harbor"
	AwaySide     = "Quay"
)

// Seat is one of the ten local players and the pick they hold for this match.
type Seat struct {
	ID    int64
	Name  string
	Pick  string
	Stake int64
}

// Seats is the opening roster. It is written once per match.
var Seats = []Seat{
	{1, "Ada", "home", 100},
	{2, "Ben", "home", 50},
	{3, "Cho", "draw", 80},
	{4, "Dia", "away", 40},
	{5, "Eli", "home", 20},
	{6, "Fay", "draw", 60},
	{7, "Gus", "away", 100},
	{8, "Hana", "home", 70},
	{9, "Ian", "draw", 30},
	{10, "Jo", "away", 90},
}

// goals maps a match minute to the score after the goal.
// The spread is early, around the hour, and late, close to a real match.
var goals = map[int64][2]int64{
	23: {1, 0},
	61: {1, 1},
	84: {2, 1},
}

func scoreAt(minute int64) (home, away int64) {
	var best int64
	for at, score := range goals {
		if at <= minute && at >= best {
			best = at
			home, away = score[0], score[1]
		}
	}
	return home, away
}

func resultOf(home, away int64) string {
	if home > away {
		return "home"
	}
	if away > home {
		return "away"
	}
	return "draw"
}

func profitOf(pick string, stake, home, away int64) int64 {
	if pick == resultOf(home, away) {
		return stake
	}
	return -stake
}
