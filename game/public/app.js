const status = document.querySelector("#status");
const homeName = document.querySelector("#home-name");
const awayName = document.querySelector("#away-name");
const homeScore = document.querySelector("#home-score");
const awayScore = document.querySelector("#away-score");
const minute = document.querySelector("#minute");
const goalList = document.querySelector("#goal-list");
const lastEvent = document.querySelector("#last-event");
const users = document.querySelector("#users");
const board = document.querySelector("#board");

function render(view) {
  const game = view.game;
  homeName.textContent = game.home;
  awayName.textContent = game.away;
  homeScore.textContent = String(game.homeScore);
  awayScore.textContent = String(game.awayScore);
  minute.textContent = game.minute + "'";
  status.textContent = label(game.status, game.minute);

  goalList.replaceChildren(
    ...view.goals.map((goal) => {
      const item = document.createElement("li");
      item.textContent = goal.minute + "'  " + goal.side + "  " + goal.score;
      return item;
    }),
  );
  lastEvent.textContent = view.lastEvent
    ? "Last change: " + view.lastEvent
    : "Waiting for the first committed change.";

  users.replaceChildren(
    ...view.users.map((user) => row([user.name, user.pick, String(user.stake)])),
  );
  board.replaceChildren(
    ...view.leaderboard.map((line) => {
      const profit = document.createElement("td");
      profit.textContent = signed(line.profit);
      profit.className = line.profit >= 0 ? "up" : "down";
      const tr = row([String(line.rank), line.name, line.pick]);
      tr.append(profit);
      return tr;
    }),
  );
}

function label(state, at) {
  if (state === "fulltime") return "Full time";
  if (state === "live") return "Live " + at + "'";
  return "Prematch";
}

function signed(value) {
  return value > 0 ? "+" + value : String(value);
}

function row(cells) {
  const tr = document.createElement("tr");
  for (const cell of cells) {
    const td = document.createElement("td");
    td.textContent = cell;
    tr.append(td);
  }
  return tr;
}

const stream = new EventSource("/api/stream");
stream.onmessage = (message) => render(JSON.parse(message.data));
