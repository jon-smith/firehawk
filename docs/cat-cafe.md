# Cat Café — a playable Firehawk example

Build a retro isometric pixel-art browser game for touch, mouse and keyboard. A shift takes about three minutes at the player's own pace. No countdown, accounts, economy or booking screens in the first version.

![Retro café gameplay mockup](cat-cafe-reference.png)

## One shift

1. Open the café. Mochi, Miso and Nori are already in the room. A visitor at the door asks to meet a playful cat.
2. Tap a cat. A small panel shows its name, personality, current need and available actions. Tap a bowl, toy or cushion to feed it, play or let it rest. A matching action makes the cat comfortable and ready to meet a visitor.
3. Select a comfortable cat and tap the visitor to introduce them. If the cat matches the request, it earns a heart. Show the cat walking over, the visitor smiling and a heart filling in. The cat then needs a break. A mismatched choice gives a hint and costs nothing.
4. Help five visitors to finish the shift. Show the five hearts, favourite moments and a replay button. Generate requests only for personalities present in the room. Each cat can always recover through care.

## Art and interaction

- Follow the mockup’s early-2000s virtual-world look. Use a fixed 2:1 isometric grid, crisp pixel edges, dark outlines and a midnight-blue backdrop. Keep the whole cutaway room visible on desktop.
- Place the espresso counter and pastry case on the left, tall windows and plants along the back, and a visitor by the teal door on the right. Keep a clear path across the wooden floor between the bowl, green rug, yellow bed and visitor.
- Miso, the sociable tuxedo, starts by the bowl. Mochi, the playful ginger tabby, bats yarn on the rug. Nori, the sleepy black cat with a white chin, curls up on the bed. Give each a portrait, nameplate and transparent pixel sprites for idle, walk, eat, play and sleep. Add blinking, tail flicks and drifting Zs.
- Put the shift number and five pixel hearts at top left. Show the visitor’s request in a speech bubble. Mark the selected cat with a yellow diamond tile and bouncing pointer. The blue bottom toolbar shows its portrait, name and three illustrated buttons labelled Feed, Play and Rest.
- Let players tap either a care object or its matching button. When a cat is ready, highlight the visitor and show “Introduce” beside them. Keep hints visible without hover. Make the same actions keyboard accessible.
- On phones, move the request above the room and dock the toolbar below. Keep hit areas larger than the sprites. Reduced motion skips walking and bouncing while retaining selection and outcome cues.

## Build and verify

1. Prototype one room, three cats and one visitor in React, TypeScript and Vite. Layer the room, furniture, moving sprites and controls separately. Use positioned DOM buttons, nearest-neighbour scaling and stepped CSS animations. Mark walkable tiles, route around furniture and sort sprites by foot position for correct overlap. Keep game rules separate from rendering. Start with placeholder sprites. Verify a new player can earn the first heart unaided, recover a tired cat and replay a full shift. Then finish the pixel art.
2. Implement a Rust Firehawk service with one record per shift. Store owner, cats, current request and progress together. Use typed actions and server-side rules. Derive progress from completed visits. Allow only the owner to play. Persist each turn with a revision guard. Keep animation timing local.
3. Generated schemas and typed custom methods are implemented in phase 4. Phase 5 connects the browser through WebSocket request/response, resumes after refresh and reloads stale state on conflict. A live integration test covers two clients attempting the same turn and another player being denied access.
4. In phases 6–7 subscribe to the shift and recover on reconnect over the same WebSocket connection. In phase 8 replace handwritten requests with the generated TypeScript client. REST is not required for Cat Café.
5. Run npm run check in examples/cat-cafe/web. Add type checking and the Vite build to that script with the prototype. Verify touch, keyboard, phone and desktop layouts. Keep framework bulk and transaction coverage in adapter tests.

## Rust service

`examples/cat-cafe/server` exposes `Cafe::with_player` with `open_shift`, `get_shift` and `play_turn`. The application supplies an authenticated player identity. MongoDB stores one record per shift. The stored request sequence and completed visits determine the current request and progress.

The shift derives generated create/update/filter types and an immutable owner channel. `play_turn` uses a typed `UpdateMethod` and a method-specific policy. Valid turns read once, run the existing update policy against that snapshot, and write using the observed revision and incarnation. Invalid choices return the unchanged record and a typed rejection without a write; stale or missing records conflict. Only the owner can read or play a shift. Replay opens a new record.

```sh
cargo test -p cat-cafe --locked
FIREHAWK_MONGODB_URI='mongodb://127.0.0.1:27017/?directConnection=true' cargo test -p cat-cafe --test mongodb --locked -- --ignored
```

The browser now uses the server for every turn. Run MongoDB locally, then start the server and Vite in separate terminals:

```sh
cargo run -p cat-cafe --locked
```

```sh
cd examples/cat-cafe/web
npm ci
npm run dev
```

Open http://localhost:5173. The WebSocket server binds to 127.0.0.1:3001 and Vite proxies `/ws`. Set `FIREHAWK_MONGODB_URI` to change the database connection, or `CAT_CAFE_ORIGIN` to allow a different browser origin. The default database is `cat_cafe`.

The browser keeps a random anonymous bearer token and shift ID in local storage. Refresh resumes the shift. Tabs subscribed to the same shift receive committed turns over their existing WebSocket connection. Concurrent turns still use revision guards. Replay starts a new shift in the tab that requested it. Live updates cover turns written by the same server process. Connection loss requires explicit reconnect; unconfirmed writes are never replayed. Clearing browser storage loses access to the old shift. The local example is not production authentication; deployment requires TLS and an appropriate identity provider.

```sh
FIREHAWK_MONGODB_URI='mongodb://127.0.0.1:27017/?directConnection=true' cargo test -p cat-cafe --test websocket --locked -- --ignored
```

Later options include rearrangeable furniture, additional cats and shared shifts with multiple player avatars. Keep these outside the first playable build.
