use super::*;
use crate::traffic::UiExchangeSummary;
use gpui_component::input::{LineDecoration, LineDecorationProvider};
use std::rc::Rc;

pub(super) struct Comparison {
    other: UiExchangeSummary,
    split: [Entity<EditorState>; 2],
    unified: Entity<EditorState>,
    pub added: usize,
    pub removed: usize,
}

const ADD: u32 = 0x162d21;
const REMOVE: u32 = 0x381e1d;

#[derive(Default)]
struct Marks(Vec<Option<u32>>);

impl LineDecorationProvider for Marks {
    fn line_decorations(&self, rows: std::ops::Range<usize>, _: &gpui::App) -> Vec<LineDecoration> {
        rows.filter_map(|i| {
            let color = self.0.get(i).copied().flatten()?;
            Some(LineDecoration::new(i).with_background(rgb(color).into()))
        })
        .collect()
    }
}

#[derive(Default)]
struct Code {
    text: String,
    marks: Marks,
}

impl Code {
    fn push(&mut self, line: &str, mark: Option<u32>) {
        if !self.marks.0.is_empty() {
            self.text.push('\n');
        }
        self.text.push_str(line);
        self.marks.0.push(mark);
    }

    fn editor(self, window: &mut Window, cx: &mut Context<Inspector>) -> Entity<EditorState> {
        let state = editor(self.text, true, window, cx);
        state.update(cx, |s, cx| {
            s.create_line_decorations_collection(Rc::new(self.marks), cx);
        });
        state
    }
}

// Alineación por líneas de JSON ya formateado. Acotada a respuestas cortas.
fn compare(before: &str, after: &str) -> Option<([Code; 3], usize, usize)> {
    let lines = |s: &str| s.lines().take(129).count();
    if lines(before).max(lines(after)) > 128 || before == after {
        return None;
    }
    let left = before.lines().collect::<Vec<_>>();
    let right = after.lines().collect::<Vec<_>>();
    let mut common = vec![vec![0u8; right.len() + 1]; left.len() + 1];
    for i in (0..left.len()).rev() {
        for j in (0..right.len()).rev() {
            common[i][j] = if left[i] == right[j] {
                1 + common[i + 1][j + 1]
            } else {
                common[i + 1][j].max(common[i][j + 1])
            };
        }
    }
    let [mut a, mut b, mut unified] = [Code::default(), Code::default(), Code::default()];
    let (mut i, mut j, mut added, mut removed) = (0, 0, 0, 0);
    while i < left.len() || j < right.len() {
        if i < left.len() && j < right.len() && left[i] == right[j] {
            for pane in [&mut a, &mut b, &mut unified] {
                pane.push(left[i], None);
            }
            i += 1;
            j += 1;
            continue;
        }
        let (start_i, start_j) = (i, j);
        while (i < left.len() || j < right.len()) && left.get(i) != right.get(j) {
            if j == right.len() || (i < left.len() && common[i + 1][j] >= common[i][j + 1]) {
                unified.push(left[i], Some(REMOVE));
                i += 1;
                removed += 1;
            } else {
                unified.push(right[j], Some(ADD));
                j += 1;
                added += 1;
            }
        }
        let old = &left[start_i..i];
        let new = &right[start_j..j];
        for k in 0..old.len().max(new.len()) {
            a.push(
                old.get(k).copied().unwrap_or_default(),
                old.get(k).map(|_| REMOVE),
            );
            b.push(
                new.get(k).copied().unwrap_or_default(),
                new.get(k).map(|_| ADD),
            );
        }
    }
    Some(([a, b, unified], added, removed))
}

impl Comparison {
    pub fn new(
        first: &str,
        other: UiExchangeSummary,
        second: String,
        window: &mut Window,
        cx: &mut Context<Inspector>,
    ) -> Option<Self> {
        let ([a, b, unified], added, removed) = compare(first, &second)?;
        let split = [a.editor(window, cx), b.editor(window, cx)];
        for side in 0..2 {
            let peer = split[1 - side].downgrade();
            let mut previous = px(0.);
            cx.observe(&split[side], move |_, source, cx| {
                let y = source.read(cx).scroll_offset().y;
                if y == previous {
                    return;
                }
                previous = y;
                let _ = peer.update(cx, |target, cx| {
                    let mut p = target.scroll_offset();
                    if p.y != y {
                        p.y = y;
                        target.set_scroll_offset(p, cx);
                    }
                });
            })
            .detach();
        }
        Some(Self {
            other,
            split,
            unified: unified.editor(window, cx),
            added,
            removed,
        })
    }

    pub fn view(&self, row: &UiExchangeSummary, unified: bool) -> Div {
        let section = |label: String, summary: &UiExchangeSummary, state: &Entity<EditorState>| {
            column()
                .flex_1()
                .h_full()
                .child(
                    line()
                        .gap(px(9.))
                        .px(px(14.))
                        .h(px(34.))
                        .border_b_1()
                        .border_color(rgb(BORDER))
                        .child(label)
                        .child(
                            div()
                                .font_family(MONO)
                                .text_size(px(12.))
                                .text_color(rgb(status_color(summary.status)))
                                .child(summary.status.to_string()),
                        )
                        .child(
                            div()
                                .text_color(rgb(DIM))
                                .child(format!("{} ms", summary.millis)),
                        ),
                )
                .child(code(state, "Comparison"))
        };
        if unified {
            return section(
                format!("Original → #{}", self.other.id),
                &self.other,
                &self.unified,
            );
        }
        div()
            .flex()
            .size_full()
            .child(
                section("Original".into(), row, &self.split[0])
                    .border_r_1()
                    .border_color(rgb(BORDER)),
            )
            .child(section(
                format!("Request #{}", self.other.id),
                &self.other,
                &self.split[1],
            ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aligns_insertions_and_replacements_and_limits_work() {
        let ([l, r, u], add, del) = compare("a\nb\nc", "a\nx\ny\nc").unwrap();
        assert_eq!((add, del), (2, 1));
        assert_eq!(l.text, "a\nb\n\nc");
        assert_eq!(r.text, "a\nx\ny\nc");
        assert_eq!(u.text, "a\nb\nx\ny\nc");
        assert!(compare("", &"x\n".repeat(129)).is_none());
        assert!(compare("unchanged", "unchanged").is_none());
    }
}
