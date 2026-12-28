// Only the coordinator rotates the generation. While a player sequences the
// race there is no server tick. A checkpoint is a batch of 30 committed rows.
use super::tail::decode_tail;
use super::*;

const LEASE: Duration = Duration::from_secs(3);

#[derive(Default)]
pub(super) struct Control {
    generation: u64,
    owner: usize,
    participants: u16,
    pub(super) since: Option<(Instant, u64)>,
    expires: Option<Instant>,
    pub(super) recovering: bool,
    migrate: bool,
    withdrawn: bool,
    relink: bool,
    offered: Vec<Vec<i32>>,
    reports: [Option<u64>; MAX_SEATS],
    edges: [[u16; MAX_SEATS]; MAX_SEATS],
}

impl Room {
    pub(super) fn player_clock(&self) -> bool {
        self.direct || self.control.recovering
    }
    pub(super) fn cutoff(&self) -> Instant {
        self.control
            .expires
            .unwrap_or(self.deadline)
            .min(self.deadline)
    }
    fn active(&self, i: usize) -> bool {
        self.seats[i].connected() && self.seats[i].ready
    }
    fn members(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.count()).filter(|&i| self.active(i) && self.control.participants & (1 << i) != 0)
    }
    fn tell(&mut self, signal: &str) {
        let msg = json!({"type":"signal","signal":signal,"tick":self.tick,
            "seq":self.control.generation,"seat":self.control.owner});
        let ids: Vec<_> = self.members().collect();
        for i in ids {
            if self.emit_to(i, msg.clone()).is_none() {
                self.seats[i].writer = None;
            }
        }
    }
    pub(super) fn elect(&mut self, after: Option<usize>) {
        if self.control.withdrawn || self.negotiating || self.player_clock() {
            return;
        }
        let mut mask = 0u16;
        for i in 0..self.count() {
            if !self.seats[i].connected() {
                continue;
            }
            if !self.active(i) || !self.seats[i].consent || self.seats[i].sent != self.tick {
                return;
            }
            mask |= 1 << i;
        }
        if mask.count_ones() < 2 {
            return;
        }
        let first = after.map_or(0, |v| v + 1);
        let Some(owner) = (first..first + self.count())
            .map(|i| i % self.count())
            .find(|i| mask & (1 << i) != 0)
        else {
            return;
        };
        self.control.relink = false;
        self.control.generation += 1;
        self.control.owner = owner;
        self.control.participants = mask;
        self.control.migrate = false;
        self.control.edges = [[0; MAX_SEATS]; MAX_SEATS];
        for s in &mut self.seats {
            s.linked = false;
            s.signals = 0;
        }
        self.negotiating = true;
        self.control.expires = Some(Instant::now() + Duration::from_secs(10));
        self.tell(&format!("star:{mask}"));
    }
    pub(super) fn start_race(&mut self) {
        // Initial server choice and later explicit withdrawal are room-wide.
        self.control.withdrawn |= self.seats.iter().any(|s| !s.consent);
        self.elect(None);
    }
    pub(super) fn resumed(&mut self, seat: usize) -> Option<()> {
        self.flush(seat)?;
        self.control.relink |= self.seats[seat].consent && !self.control.withdrawn;
        self.try_relink();
        Some(())
    }
    // Triggered by admission, replay acknowledgements and recovery completion.
    // Keep the current owner when the original creator comes back.
    pub(super) fn try_relink(&mut self) {
        if !self.control.relink || self.player_clock() || self.negotiating {
            return;
        }
        if self
            .seats
            .iter()
            .any(|s| s.connected() && self.tick > s.ack + ACK_EVERY)
        {
            return;
        }
        let previous = (self.control.owner + self.count() - 1) % self.count();
        self.elect(Some(previous));
    }
    // A new socket cannot participate in an earlier generation's recovery
    // barrier, even when it has the same seat and a valid return grant.
    pub(super) fn rejoining(&mut self, seat: usize) {
        self.control.participants &= !(1 << seat);
        self.control.reports[seat] = None;
        self.control.migrate = false;
        self.freeze();
    }
    pub(super) fn loss(&mut self, seat: usize) {
        let owner = self.control.owner;
        if self.direct || self.control.recovering {
            if seat == owner {
                self.control.migrate = true;
            }
            self.freeze();
        } else if self.negotiating {
            self.cancel_star();
            if seat == owner {
                self.elect(Some(owner));
            }
        } else if seat == owner && self.control.generation > 0 {
            self.elect(Some(owner));
        }
    }
    fn cancel_star(&mut self) {
        self.negotiating = false;
        self.control.expires = None;
        self.tell("relay");
    }
    fn freeze(&mut self) {
        if !self.direct && !self.control.recovering {
            if self.negotiating {
                self.cancel_star();
            }
            return;
        }
        if !self.control.recovering {
            self.direct = false;
            self.negotiating = false;
            self.control.recovering = true;
            self.control.reports.fill(None);
            self.control.offered.clear();
            self.control.expires = Some(Instant::now() + LEASE);
            self.tell("freeze");
        }
        self.finish_recovery();
    }
    fn finish_recovery(&mut self) {
        if self.members().any(|i| self.control.reports[i].is_none()) {
            return;
        }
        for row in self.control.offered.drain(..) {
            self.tick += 1;
            self.history.push_back((self.tick, row));
        }
        self.control.recovering = false;
        self.control.expires = None;
        self.control.since = None;
        self.tell("relay");
        for i in 0..self.count() {
            let s = &mut self.seats[i];
            if let Some(end) = self.control.reports[i] {
                s.sent = end;
                s.ack = s.ack.min(end);
                if let Some((_, axes)) = self.history.back() {
                    s.latest.copy_from_slice(&axes[4 * i..4 * i + 4]);
                }
            }
            if self.flush(i).is_none() {
                self.seats[i].writer = None;
            }
        }
        if self.control.migrate {
            self.elect(Some(self.control.owner));
        }
        self.try_relink();
    }
    pub(super) fn timeout_control(&mut self) {
        if self.control.recovering {
            for i in 0..self.count() {
                if self.control.reports[i].is_none() && self.control.participants & (1 << i) != 0 {
                    self.seats[i].writer = None;
                    if i == self.control.owner {
                        self.control.migrate = true;
                    }
                }
            }
            self.finish_recovery();
        } else if self.direct {
            self.control.migrate = true;
            self.freeze();
        } else {
            self.cancel_star();
        }
    }

    fn paced(&self, end: u64) -> bool {
        self.control.since.is_some_and(|(at, base)| {
            end <= HISTORY as u64 && end <= base + (at.elapsed().as_secs_f64() * 60.0) as u64 + 8
        })
    }

    pub(super) fn control_frame(&mut self, seat: usize, frame: &Value) -> Option<()> {
        let signal = frame["signal"].as_str()?;
        if signal == "relay" {
            self.seats[seat].consent = false;
            self.control.withdrawn = true;
            self.control.relink = false;
            self.freeze();
            return Some(());
        }
        let (kind, rest) = signal.split_once(':')?;
        let (gen_str, data) = rest.split_once(':').unwrap_or((rest, ""));
        let generation = gen_str.parse::<u64>().ok()?;
        if generation != self.control.generation
            || !self.active(seat)
            || self.control.participants & (1 << seat) == 0
        {
            return Some(());
        }
        let owner = self.control.owner;
        match kind {
            "lost" | "yield" => {
                if kind == "yield" && seat == owner {
                    self.control.migrate = true;
                }
                self.freeze();
            }
            "linked" if self.negotiating => {
                if self.seats[seat].linked {
                    return None;
                }
                self.seats[seat].linked = true;
                if self.members().all(|i| self.seats[i].linked) {
                    if self.members().any(|i| self.seats[i].sent != self.tick) {
                        self.cancel_star();
                        return Some(());
                    }
                    self.negotiating = false;
                    self.direct = true;
                    self.control.since = Some((Instant::now(), self.tick));
                    self.control.expires = Some(Instant::now() + LEASE);
                    self.tell("direct");
                }
            }
            "edge" if self.negotiating => {
                let (dest, rtc) = data.split_once(':')?;
                let dest = dest.parse::<usize>().ok()?;
                let peers = self.members().count().saturating_sub(1) as u16;
                if dest == seat
                    || dest >= self.count()
                    || !self.members().any(|i| i == seat)
                    || !self.members().any(|i| i == dest)
                    || !rtc.starts_with("rtc:")
                {
                    return None;
                }
                if self.control.edges[seat][dest] >= 64 || self.seats[seat].signals >= 64 * peers {
                    return None;
                }
                self.control.edges[seat][dest] += 1;
                self.seats[seat].signals += 1;
                return self.emit_to(
                    dest,
                    json!({"type":"signal","signal":format!("edge:{generation}:{seat}:{rtc}")}),
                );
            }
            "batch" if self.direct => {
                let end = frame["tick"].as_u64()?;
                if seat != owner || end != self.tick + ACK_EVERY || !self.paced(end) {
                    return None;
                }
                let rows = decode_tail(data, self.count())?;
                if rows.len() != ACK_EVERY as usize {
                    return None;
                }
                for row in rows {
                    self.tick += 1;
                    self.history.push_back((self.tick, row));
                }
                self.control.expires = Some(Instant::now() + LEASE);
                if self
                    .members()
                    .any(|i| self.tick > self.seats[i].ack + AHEAD)
                {
                    self.freeze();
                }
            }
            "tail" if self.control.recovering => {
                let end = frame["tick"].as_u64()?;
                if self.control.reports[seat].is_some()
                    || end > self.tick + AHEAD
                    || end + AHEAD < self.tick
                    || !self.paced(end)
                {
                    return None;
                }
                let rows = decode_tail(data, self.count())?;
                if rows.len() as u64 != end.saturating_sub(self.tick) {
                    return None;
                }
                if self.control.offered.iter().zip(&rows).any(|(a, b)| a != b) {
                    self.deadline = Instant::now();
                    self.tell("desync");
                    return None;
                }
                if rows.len() > self.control.offered.len() {
                    self.control.offered = rows;
                }
                self.control.reports[seat] = Some(end);
                self.finish_recovery();
            }
            _ => {}
        }
        Some(())
    }
}
