# Cat Café

Create a café with the classic or loft layout, name its randomly assigned cats, and visit other cafés. In the loft, walk to the foot of the staircase on the right, then press ↑ to climb and ↓ to descend. Move with the arrow buttons or focus a movement button and use your arrow keys. Everyone in a café sees the other visitors move and receives live cat name updates. Only a café’s creator can name its cats.

## Run locally

Start MongoDB, then start the Rust server and Vite in separate terminals.

```sh
cargo run -p cat-cafe --locked
```

```sh
cd examples/cat-cafe/web
npm ci
npm run dev
```

Open [Cat Café](http://localhost:5173). Vite proxies the WebSocket connection to `127.0.0.1:3001`. Use `FIREHAWK_MONGODB_URI` to change the MongoDB connection and `CAT_CAFE_ORIGIN` to change the allowed browser origin. The default database is `cat_cafe`.

Use a second browser profile or private window to test with another player. Tabs in the same profile share an anonymous browser identity and one active visit. Clearing browser storage loses access to cafés created by that identity.

## Data and presence

The directory loads a page of recent cafés and subscribes to new listings while the browser tab is visible. The directory feed carries café listings only.

The server calls Firehawk’s `subscribe` for the active café record. Switching cafés drops the previous feed and removes the old avatar. Each new visit begins at the entrance. A player gets ten seconds to reconnect after a detected disconnect and resume the same visit.

Player positions use unconditional Firehawk upserts with an internal revision and no revision history. Presence is held in the example server process, and only players with an active visit or a reconnect grace period appear on the café floor.

```sh
cargo test -p cat-cafe --locked
FIREHAWK_MONGODB_URI='mongodb://127.0.0.1:27017/?directConnection=true' cargo test -p cat-cafe --test websocket --locked -- --ignored
```

## Room layouts

Each café stores a layout ID. The [classic layout](../examples/cat-cafe/web/rooms/classic/layout.json) and [loft layout](../examples/cat-cafe/web/rooms/loft/layout.json) each live beside their artwork. Café records created before layout IDs use the classic room. Rebuild and restart the Rust server after editing a layout so movement uses the same data as the browser.

- Set `image` and `size` to match the artwork. Each floor’s `origin`, `column`, and `row` place sprite feet using percentages of that image. `depth` controls the drawing order between floors.
- Set each floor’s grid dimensions and blocked tiles. The server accepts movement only to walkable tiles.
- Set the entrance and one cat spot per resident. A tile address includes its floor, column (`x`), and row (`y`).
- Use links to connect tiles across floors. Each link has a source tile, an arrow direction, and a destination tile. Add a separate return link for stairs that work both ways.
