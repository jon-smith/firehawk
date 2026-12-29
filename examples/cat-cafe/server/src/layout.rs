use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LayoutId {
    #[default]
    Classic,
    Loft,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct Tile {
    #[serde(default = "ground")]
    pub floor: String,
    pub x: u8,
    pub y: u8,
}

fn ground() -> String {
    "ground".to_owned()
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
pub enum Direction {
    Up,
    Down,
    Left,
    Right,
}

#[derive(Deserialize)]
struct Floor {
    width: u8,
    height: u8,
    blocked: Vec<Cell>,
}

#[derive(Deserialize, Eq, Hash, PartialEq)]
struct Cell {
    x: u8,
    y: u8,
}

#[derive(Deserialize)]
struct Link {
    from: Tile,
    direction: Direction,
    to: Tile,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Layout {
    pub entrance: Tile,
    pub cat_spots: Vec<Tile>,
    floors: HashMap<String, Floor>,
    links: Vec<Link>,
}

impl Layout {
    pub fn load(id: LayoutId) -> Result<Self, &'static str> {
        let source = match id {
            LayoutId::Classic => include_str!("../../web/rooms/classic/layout.json"),
            LayoutId::Loft => include_str!("../../web/rooms/loft/layout.json"),
        };
        let layout: Self = serde_json::from_str(source).map_err(|_| "invalid café layout JSON")?;
        layout.validate()?;
        Ok(layout)
    }

    fn validate(&self) -> Result<(), &'static str> {
        for floor in self.floors.values() {
            if floor.width == 0 || floor.height == 0 {
                return Err("café floors must have a width and height");
            }
            if floor
                .blocked
                .iter()
                .any(|cell| cell.x >= floor.width || cell.y >= floor.height)
            {
                return Err("blocked tile lies outside its café floor");
            }
        }

        if !self.walkable(&self.entrance) || !self.cat_spots.iter().all(|tile| self.walkable(tile))
        {
            return Err("café entrance and cat spots must be walkable");
        }

        let mut exits = HashSet::new();
        for link in &self.links {
            if !self.walkable(&link.from) || !self.walkable(&link.to) {
                return Err("café links must connect walkable tiles");
            }
            if !exits.insert((&link.from, link.direction)) {
                return Err("café tile has more than one exit in the same direction");
            }
        }
        Ok(())
    }

    fn walkable(&self, tile: &Tile) -> bool {
        self.floors.get(&tile.floor).is_some_and(|floor| {
            tile.x < floor.width
                && tile.y < floor.height
                && !floor.blocked.contains(&Cell {
                    x: tile.x,
                    y: tile.y,
                })
        })
    }

    pub fn step(&self, tile: &Tile, direction: Direction) -> Option<Tile> {
        if let Some(link) = self
            .links
            .iter()
            .find(|link| &link.from == tile && link.direction == direction)
        {
            return Some(link.to.clone());
        }
        let (x, y) = match direction {
            Direction::Up => (tile.x, tile.y.checked_sub(1)?),
            Direction::Down => (tile.x, tile.y.checked_add(1)?),
            Direction::Left => (tile.x.checked_sub(1)?, tile.y),
            Direction::Right => (tile.x.checked_add(1)?, tile.y),
        };
        let destination = Tile {
            floor: tile.floor.clone(),
            x,
            y,
        };
        self.walkable(&destination).then_some(destination)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classic_layout_uses_the_door_and_blocks_movement_into_furniture() -> Result<(), &'static str>
    {
        let layout = Layout::load(LayoutId::Classic)?;
        assert_eq!(
            layout.entrance,
            Tile {
                floor: ground(),
                x: 8,
                y: 0
            }
        );
        assert_eq!(layout.step(&layout.entrance, Direction::Up), None);
        assert_eq!(
            layout.step(
                &Tile {
                    floor: ground(),
                    x: 8,
                    y: 3
                },
                Direction::Down
            ),
            None
        );
        Ok(())
    }

    #[test]
    fn stairs_connect_floors_only_at_their_configured_exits()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut layout: Layout = serde_json::from_str(
            r#"{
            "entrance": {"floor":"ground","x":0,"y":0},
            "catSpots": [],
            "floors": {
                "ground": {"width":2,"height":1,"blocked":[]},
                "upper": {"width":1,"height":1,"blocked":[]}
            },
            "links": [
                {"from":{"floor":"ground","x":1,"y":0},"direction":"Up","to":{"floor":"upper","x":0,"y":0}},
                {"from":{"floor":"upper","x":0,"y":0},"direction":"Down","to":{"floor":"ground","x":1,"y":0}}
            ]
        }"#,
        )?;
        layout.validate()?;
        assert_eq!(layout.step(&layout.entrance, Direction::Up), None);
        let foot = layout
            .step(&layout.entrance, Direction::Right)
            .ok_or("missing stair entrance")?;
        let upstairs = layout
            .step(&foot, Direction::Up)
            .ok_or("missing stair exit")?;
        assert_eq!(upstairs.floor, "upper");
        assert_eq!(layout.step(&upstairs, Direction::Down), Some(foot));
        layout.links.push(Link {
            from: upstairs.clone(),
            direction: Direction::Down,
            to: upstairs,
        });
        assert_eq!(
            layout.validate(),
            Err("café tile has more than one exit in the same direction")
        );
        Ok(())
    }
}
