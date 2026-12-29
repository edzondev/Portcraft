//! Las transiciones avanzan con el reloj del sistema, sin temporizadores por fila.
use gpui::{ScrollDelta, ScrollHandle, Window, point, px};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub(super) struct Tween {
    from: f32,
    to: f32,
    start: Instant,
    duration: Duration,
}

impl Tween {
    pub fn at(value: f32) -> Self {
        Self {
            from: value,
            to: value,
            start: Instant::now(),
            duration: Duration::ZERO,
        }
    }

    pub fn retarget(&mut self, to: f32, millis: u64) {
        let now = Instant::now();
        *self = Self {
            from: self.sample(now),
            to,
            start: now,
            duration: Duration::from_millis(millis),
        };
    }

    fn sample(&self, now: Instant) -> f32 {
        let elapsed = now.saturating_duration_since(self.start);
        if elapsed >= self.duration {
            return self.to;
        }
        let remaining = 1. - elapsed.as_secs_f32() / self.duration.as_secs_f32();
        self.to + (self.from - self.to) * remaining.powi(3)
    }

    pub fn frame(&mut self, window: &Window, reduced: bool) -> f32 {
        let now = Instant::now();
        if reduced || now.saturating_duration_since(self.start) >= self.duration {
            self.from = self.to;
        } else if self.from != self.to {
            window.request_animation_frame();
            return self.sample(now);
        }
        self.to
    }
}

#[derive(Default)]
pub(super) struct Glide(Option<Tween>);

impl Glide {
    pub fn moving(&self) -> bool {
        self.0.is_some()
    }
    pub fn cancel(&mut self) {
        self.0 = None;
    }

    /// Acompaña un cambio de posición del contenido, para no volver a la anterior.
    pub fn shift(&mut self, by: f32) {
        if let Some(tween) = &mut self.0 {
            tween.from += by;
            tween.to += by;
        }
    }

    pub fn wheel(&mut self, handle: &ScrollHandle, delta: ScrollDelta, reduced: bool) -> bool {
        if reduced || delta.precise() {
            self.cancel();
            return false;
        }
        let step = f32::from(delta.pixel_delta(px(21.)).y);
        if step == 0. {
            return false;
        }
        let y = f32::from(handle.offset().y);
        let pending = self.0.map_or(0., |t| t.to - y);
        let max = f32::from(handle.max_offset().y);
        let mut tween = Tween::at(y);
        tween.retarget(destination(y, pending, step, max), 170);
        self.0 = Some(tween);
        true
    }

    pub fn advance(&mut self, handle: &ScrollHandle, window: &Window, reduced: bool) {
        if let Some(tween) = &mut self.0 {
            let y = tween.frame(window, reduced);
            handle.set_offset(point(px(0.), px(y).clamp(-handle.max_offset().y, px(0.))));
            if tween.from == tween.to {
                self.cancel();
            }
        }
    }
}

fn destination(y: f32, pending: f32, step: f32, max: f32) -> f32 {
    let carry = if pending.signum() == step.signum() {
        pending
    } else {
        0.
    };
    (y + carry + step).clamp(-max, 0.)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn animation_tracks_elapsed_time_and_stops() {
        let mut t = Tween::at(0.);
        t.retarget(1., 160);
        assert_eq!(t.sample(t.start), 0.);
        assert_eq!(t.sample(t.start + Duration::from_millis(80)), 0.875);
        assert_eq!(t.sample(t.start + Duration::from_millis(500)), 1.);
    }

    #[test]
    fn wheel_accumulates_and_reverses_without_overshoot() {
        assert_eq!(destination(-20., -40., -60., 200.), -120.);
        assert_eq!(destination(-90., -40., 30., 200.), -60.);
        assert_eq!(destination(-10., -40., -600., 200.), -200.);
        assert_eq!(destination(-10., 40., 60., 200.), 0.);
    }
}
