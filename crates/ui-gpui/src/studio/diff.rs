//! Comparación de dos intercambios que elige el usuario.
use std::rc::Rc;

use gpui::WeakEntity;
use gpui_component::diff::{Diff, DiffFile, DiffHunkSeparator, DiffMode, DiffState};

use super::{
    compare::{Section, compare},
    inspector::styles,
    *,
};

pub(super) struct Comparison {
    studio: WeakEntity<Studio>,
    sides: [Option<UiExchangeSummary>; 2],
    /// Lado que cambia al elegir una fila de la tabla.
    active: usize,
    mode: DiffMode,
    outcome: Outcome,
    /// Al sustituirla se cancela la comparación anterior.
    comparing: Task<()>,
}

enum Outcome {
    /// Falta elegir uno de los dos.
    Choosing,
    Comparing,
    /// La captura ya no tiene alguno de los dos.
    Gone,
    Ready {
        state: Entity<DiffState>,
        sections: Rc<Vec<Section>>,
    },
}

impl Comparison {
    pub fn new(
        studio: WeakEntity<Studio>,
        sides: [Option<UiExchangeSummary>; 2],
        active: usize,
        source: &dyn TrafficSource,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut view = Self {
            studio,
            sides,
            active,
            mode: DiffMode::Split,
            outcome: Outcome::Choosing,
            comparing: Task::ready(()),
        };
        view.compare(source, cx);
        view
    }

    /// Los dos lados y sus diferencias, cuando ya se han comparado.
    #[cfg(test)]
    pub fn compared(&self) -> Option<(&[Option<UiExchangeSummary>; 2], &[Section])> {
        match &self.outcome {
            Outcome::Ready { sections, .. } => Some((&self.sides, sections)),
            _ => None,
        }
    }

    pub fn ids(&self) -> impl Iterator<Item = u64> {
        self.sides.iter().flatten().map(|row| row.id)
    }

    /// Pone una fila en el lado activo.
    pub fn choose(
        &mut self,
        row: UiExchangeSummary,
        source: &dyn TrafficSource,
        cx: &mut Context<Self>,
    ) {
        self.sides[self.active] = Some(row);
        self.compare(source, cx);
    }

    /// Vuelve a comparar si alguno de los dos ha terminado o ha empezado a responder. `rows` son las
    /// filas que acaban de llegar: en pausa, la tabla puede no tenerlas.
    pub fn refresh(
        &mut self,
        rows: &[UiExchangeSummary],
        source: &dyn TrafficSource,
        cx: &mut Context<Self>,
    ) {
        let mut changed = false;
        for side in self.sides.iter_mut().flatten() {
            // Uno terminado ya no cambia: lo que llegue de él es anterior.
            if side.in_progress()
                && let Some(row) = rows.iter().rfind(|row| row.id == side.id)
                && (row.status, &row.state) != (side.status, &side.state)
            {
                *side = row.clone();
                changed = true;
            }
        }
        if changed {
            self.compare(source, cx);
        }
    }

    fn compare(&mut self, source: &dyn TrafficSource, cx: &mut Context<Self>) {
        cx.notify();
        let [Some(left), Some(right)] = &self.sides else {
            self.outcome = Outcome::Choosing;
            return;
        };
        let [left, right] = [left, right].map(|row| source.content(row));
        let compared = cx.background_spawn(async move {
            let (left, right) = (left.await?, right.await?);
            let sections = compare([&left, &right]);
            Some(([left.row, right.row], sections))
        });
        self.outcome = Outcome::Comparing;
        self.comparing = cx.spawn(async move |view, cx| {
            let compared = compared.await;
            // Solo falla si se cerró la comparación.
            let _ = view.update(cx, |view, cx| view.show(compared, cx));
        });
    }

    fn show(
        &mut self,
        compared: Option<([UiExchangeSummary; 2], Vec<Section>)>,
        cx: &mut Context<Self>,
    ) {
        cx.notify();
        let Some((rows, sections)) = compared else {
            self.outcome = Outcome::Gone;
            return;
        };
        // Las que se compararon: las que se eligieron pueden ser anteriores.
        self.sides = rows.map(Some);
        let files: Vec<_> = sections
            .iter()
            .map(|section| section.file.clone())
            .collect();
        let mode = self.mode;
        self.outcome = Outcome::Ready {
            state: cx.new(|cx| {
                DiffState::new(files, cx)
                    .with_mode(mode)
                    .with_syntax_highlighter(|language, text| styles(text, language == "json"))
            }),
            sections: Rc::new(sections),
        };
    }

    fn side(&self, index: usize, cx: &Context<Self>) -> impl IntoElement {
        let active = self.active == index;
        let (sign, color) = [("−", CORAL), ("+", GREEN)][index];
        let mono = |text: String| div().font_family(MONO).text_size(px(12.)).child(text);
        line()
            .id(("side", index))
            .flex_1()
            .min_w_0()
            .h(px(28.))
            .px(px(10.))
            .gap(px(8.))
            .rounded(px(6.))
            .border_1()
            .border_color(rgb(if active { BLUE } else { BORDER }))
            .cursor_pointer()
            .hover(|s| s.bg(rgb(RAISED)))
            .tooltip(|window, cx| {
                Tooltip::new("Then choose its request in the table").build(window, cx)
            })
            .child(mono(sign.to_owned()).text_color(rgb(color)))
            .map(|side| match &self.sides[index] {
                None => side
                    .text_color(rgb(MUTED))
                    .child("Choose a request in the table"),
                Some(row) => side
                    .child(mono(format!("#{}", row.id)).text_color(rgb(DIM)))
                    .child(mono(row.method.clone()))
                    .child(
                        mono(format!("{}{}", row.host, row.url_path()))
                            .min_w_0()
                            .truncate()
                            .text_color(rgb(MUTED)),
                    )
                    .child(mono(row.status_label()).text_color(rgb(status_color(row)))),
            })
            .on_click(cx.listener(move |this, _, _, cx| {
                this.active = index;
                cx.notify();
            }))
    }

    fn mode(&self, name: &'static str, mode: DiffMode, cx: &Context<Self>) -> impl IntoElement {
        line()
            .id(name)
            .cursor_pointer()
            .rounded(px(4.))
            .h(px(22.))
            .px(px(8.))
            .text_size(px(12.5))
            .text_color(rgb(MUTED))
            .when(self.mode == mode, |s| {
                s.bg(rgb(0x2b2d32)).text_color(rgb(TEXT))
            })
            .child(name)
            .on_click(cx.listener(move |this, _, _, cx| {
                this.mode = mode;
                if let Outcome::Ready { state, .. } = &this.outcome {
                    state.update(cx, |state, cx| state.set_mode(mode, cx));
                }
                cx.notify();
            }))
    }
}

/// La sección que el visor enseña como `file`.
fn find<'a>(sections: &'a [Section], file: &DiffFile) -> Option<&'a Section> {
    sections
        .iter()
        .find(|section| section.file.path() == file.path())
}

impl Render for Comparison {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let bar = line()
            .bg(rgb(BASE))
            .h(px(41.))
            .px(px(14.))
            .gap(px(10.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(glyph("compare"))
            .child(self.side(0, cx))
            .child(self.side(1, cx))
            .child(
                line()
                    .bg(rgb(0x202125))
                    .rounded(px(6.))
                    .p(px(2.))
                    .child(self.mode("Split", DiffMode::Split, cx))
                    .child(self.mode("Unified", DiffMode::Unified, cx)),
            )
            .child(
                tool("close-diff", "close", "Close").on_click(cx.listener(|this, _, _, cx| {
                    // Solo falla si la ventana se cerró.
                    let _ = this
                        .studio
                        .update(cx, |studio, cx| studio.set_tool(None, cx));
                })),
            );
        let content = match &self.outcome {
            Outcome::Choosing => "Choose the other request in the table".into_any_element(),
            Outcome::Comparing => "Comparing…".into_any_element(),
            Outcome::Gone => "One of these requests is no longer in the capture".into_any_element(),
            Outcome::Ready { state, sections } => {
                let (notices, infos) = (sections.clone(), sections.clone());
                Diff::new(state)
                    .size_full()
                    .bg(rgb(PANEL))
                    .font_family(MONO)
                    .font_weight(gpui::FontWeight(350.))
                    .text_size(px(13.))
                    .hunk_separator(DiffHunkSeparator::LineInfo)
                    .notice(move |file, _, _| {
                        let notice = find(&notices, file)?.notice.clone()?;
                        let text = div().px(px(14.)).py(px(8.)).font_family(SANS);
                        Some(text.text_color(rgb(MUTED)).child(notice))
                    })
                    .render_header_suffix(move |file, _, _| {
                        let info = find(&infos, file).map(|section| section.info.clone());
                        div()
                            .mr(px(8.))
                            .text_size(px(12.))
                            .text_color(rgb(DIM))
                            .children(info)
                    })
                    .into_any_element()
            }
        };
        column()
            .size_full()
            .text_color(rgb(TEXT))
            .border_t_1()
            .border_color(rgb(BORDER))
            .child(bar)
            .child(
                column()
                    .flex_1()
                    .items_center()
                    .justify_center()
                    .text_color(rgb(MUTED))
                    .child(content),
            )
    }
}
