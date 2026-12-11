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
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenWritesEachSchemaOnce(t *testing.T) {
	room := openRoom(t)
	counts := room.TakeCounts()
	assert.Equal(t, 10, counts.Users)
	assert.Equal(t, 1, counts.Games)
	assert.Equal(t, 10, counts.Leaderboard)

	view, err := room.Snapshot()
	require.NoError(t, err)
	require.Len(t, view.Users, 10)
	assert.Equal(t, "prematch", view.Game.Status)
	assert.Equal(t, "Cho", view.Leaderboard[0].Name)
	assert.Equal(t, int64(80), view.Leaderboard[0].Profit)
	assert.False(t, view.Leaderboard[0].Locked)
}

func TestClockGoalsAndFinalWhistleSetTheBoard(t *testing.T) {
	room := openRoom(t)
	room.TakeCounts()

	require.NoError(t, room.Tick(23))
	view, err := room.Snapshot()
	require.NoError(t, err)
	assert.Equal(t, int64(1), view.Game.HomeScore)
	assert.Equal(t, int64(0), view.Game.AwayScore)
	assert.Equal(t, "Ada", view.Leaderboard[0].Name)
	assert.Equal(t, "Harbor", view.Goals[0].Side)

	require.NoError(t, room.Tick(23))
	again, err := room.Snapshot()
	require.NoError(t, err)
	assert.Equal(t, view.Game, again.Game)
	assert.Len(t, again.Goals, 1)

	require.NoError(t, room.Tick(61))
	level, err := room.Snapshot()
	require.NoError(t, err)
	assert.Equal(t, "Cho", level.Leaderboard[0].Name)

	require.NoError(t, room.Tick(90))
	final, err := room.Snapshot()
	require.NoError(t, err)
	assert.Equal(t, "fulltime", final.Game.Status)
	assert.Equal(t, int64(2), final.Game.HomeScore)
	assert.Equal(t, int64(1), final.Game.AwayScore)
	assert.Equal(t, "Ada", final.Leaderboard[0].Name)
	assert.True(t, final.Leaderboard[0].Locked)
}

func TestEachSchemaPublishesAtItsOwnRate(t *testing.T) {
	room := openRoom(t)
	room.TakeCounts()
	for minute := int64(1); minute <= MatchMinutes; minute++ {
		require.NoError(t, room.Tick(minute))
	}
	counts := room.TakeCounts()
	assert.Equal(t, 0, counts.Users)
	assert.Equal(t, MatchMinutes, counts.Games)
	assert.Equal(t, 40, counts.Leaderboard)

	final, err := room.Snapshot()
	require.NoError(t, err)
	assert.Equal(t, "fulltime", final.Game.Status)
	assert.Len(t, final.Goals, 3)
}

func TestStateEndpointReturnsTheRoom(t *testing.T) {
	room := openRoom(t)
	server := httptest.NewServer(NewHandler(room))
	t.Cleanup(server.Close)

	response, err := http.Get(server.URL + "/api/state")
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, response.StatusCode)
	assert.Contains(t, string(body), `"name":"Ada"`)
	assert.Contains(t, string(body), `"home":"Harbor"`)

	page, err := http.Get(server.URL + "/")
	require.NoError(t, err)
	defer page.Body.Close()
	html, err := io.ReadAll(page.Body)
	require.NoError(t, err)
	assert.Contains(t, string(html), "Leaderboard")
}

func openRoom(t *testing.T) *Room {
	t.Helper()
	room, err := Open()
	require.NoError(t, err)
	return room
}
