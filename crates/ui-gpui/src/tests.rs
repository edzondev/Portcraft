use crate::fixture::Fixture;
use crate::traffic::*;

fn sample() -> Traffic {
    let mut state = Traffic::default();
    state.ingest(Fixture::default().take_batch(10_000));
    state
}

#[test]
fn combined_query_matches_method_status_and_text() {
    let mut state = sample();
    state.search("Method:post STATUS:4xx /ORders");
    assert!(!state.visible.is_empty());
    for row in state.visible_rows() {
        assert_eq!(row.method, "POST");
        assert!((400..500).contains(&row.status.unwrap()));
        assert!(row.path.contains("/orders"));
    }
    state.search("status:503");
    assert!(!state.visible.is_empty());
    assert!(state.visible_rows().all(|r| r.status == Some(503)));
    state.search("method:get status:invalid");
    assert!(state.visible.is_empty());
    state.search("  ");
    assert_eq!(state.visible.len(), 10_000);
}

#[test]
fn host_includes_port_and_composes_with_error_filter() {
    let mut state = sample();
    state.set_scope(Scope::Host("localhost:8787".into()));
    state.set_errors(true);
    assert!(!state.visible.is_empty());
    assert!(
        state
            .visible_rows()
            .all(|r| r.host == "localhost:8787" && r.status >= Some(400))
    );
    state.set_errors(false);
    assert_eq!(state.visible.len(), state.hosts["localhost:8787"]);
}

#[test]
fn selection_tracks_identity_and_never_displays_hidden_detail() {
    let mut state = sample();
    state.select(42);
    let selected = state.selected().unwrap().clone();
    state.search(&selected.path);
    assert_eq!(state.selected().unwrap().id, selected.id);
    state.search("missing-host.invalid");
    assert!(state.selected().is_none());
    state.select(u64::MAX);
    assert!(state.selected().is_none());
}

#[test]
fn pause_ignores_arrivals_clear_keeps_pause_and_resets_selection_and_hosts() {
    let mut source = Fixture::default();
    let mut state = Traffic::default();
    state.ingest(source.take_batch(3));
    state.select(1);
    state.toggle_pause(&mut source);
    state.ingest(source.take_batch(2));
    assert_eq!(state.visible.len(), 3);
    state.clear();
    assert!(state.paused && state.visible.is_empty() && state.hosts.is_empty());
    assert!(state.selected().is_none());
    state.toggle_pause(&mut source);
    state.ingest(source.take_batch(1));
    assert_eq!(state.visible_rows().next().unwrap().id, 6);
}

#[test]
fn preview_bounds_work_and_preserves_utf8() {
    let show = |body: &str| {
        let start = &body.as_bytes()[..body.len().min(BODY_LIMIT)];
        UiBody::new(start, body.len(), false)
    };
    let exact = "x".repeat(BODY_LIMIT);
    let whole = show(&exact);
    assert_eq!((whole.text, whole.extent), (exact.clone(), Extent::Full));
    let cut = show(&format!("{}🧪{}", &exact[1..], "y".repeat(2_000_000)));
    assert!(
        cut.text
            .starts_with(&format!("{}\n… truncated", &exact[1..]))
    );
    assert_eq!(cut.extent, Extent::Preview);
}

#[test]
fn fixture_has_large_json_and_server_errors() {
    let state = sample();
    let row = state.visible_rows().find(|r| r.bytes > 1_000_000).unwrap();
    let [_, (_, body)] = Fixture::messages(row);
    assert_eq!(body.len(), row.bytes);
    assert!(body.starts_with('{'));
    assert!(state.visible_rows().any(|r| r.status >= Some(500)));
}

#[test]
fn pasted_url_and_new_arrivals_share_the_same_filter() {
    let mut fixture = Fixture::default();
    let mut state = Traffic::default();
    state.ingest(fixture.take_batch(8));
    let url = state.row(7).unwrap().url();
    state.search(&url);
    assert_eq!(state.visible.len(), 1);
    let mut next = fixture.take_batch(3);
    // El contenido del lote es explícito y no depende del período del generador.
    let mut matching = state.row(0).unwrap().clone();
    matching.id = 12;
    next.push(matching.clone());
    matching.id = 13;
    next.push(matching);
    state.ingest(next);
    assert_eq!(state.visible.len(), 3);
    assert!(state.visible_rows().all(|row| row.url() == url));
}

#[test]
fn fixture_content_lengths_match_including_empty_responses() {
    let mut fixture = Fixture::default();
    for row in fixture.take_batch(100) {
        let messages = Fixture::messages(&row);
        assert_eq!(messages[1].1.len(), row.bytes);
        for (headers, body) in messages {
            assert!(headers.contains(&format!("content-length: {}", body.len())));
        }
    }
}

/// Para comparar hace falta el cuerpo entero, también si no cabe en la vista previa.
#[tokio::test]
async fn fixture_content_is_complete_and_its_replays_are_linked() {
    let mut fixture = Fixture::default();
    let rows = fixture.take_batch(200);
    let large = rows.iter().find(|row| row.bytes > BODY_LIMIT).unwrap();
    let [_, response] = fixture.content(large).await.unwrap().content;
    assert_eq!(
        (response.body.len(), response.size),
        (large.bytes, large.bytes)
    );

    let replay = rows.iter().find(|row| row.replay_of.is_some()).unwrap();
    let original = rows.iter().find(|row| Some(row.id) == replay.replay_of);
    let original = original.unwrap();
    assert_eq!(original.url(), replay.url());
    assert_ne!(original.status, replay.status);
}

#[test]
fn bodies_that_are_not_utf8_are_shown_or_labelled() {
    let latin1 = UiBody::new(b"caf\xe9 con leche", 14, false);
    assert_eq!(latin1.text, "caf\u{fffd} con leche");
    let gzip = UiBody::new(b"\x1f\x8b\x08\x00", 4, false);
    assert_eq!(gzip.text, "Binary content · 4 B");
    // Un cuerpo entero que acaba a medias sí tiene un byte inválido: no se oculta.
    assert_eq!(UiBody::new(b"a\xf0\x9f", 3, false).text, "a\u{fffd}");
}

#[test]
fn selection_and_totals_follow_what_is_discarded() {
    let mut fixture = Fixture::default();
    let mut state = Traffic::default();
    state.ingest(fixture.take_batch(7));
    state.select(1);
    state.forget(&[1], 0);
    assert!(state.selected().is_none());
    state.select(4);
    state.forget(&[2], 0);
    assert_eq!(state.selected().unwrap().id, 4);
    assert_eq!(state.len(), 5);
    assert_eq!(state.visible, [3, 4, 5, 6, 7]);
    let hosts = state.hosts.clone();
    assert_eq!(hosts.values().sum::<usize>(), 5);
    let bytes: usize = state.visible_rows().map(|row| row.bytes).sum();
    assert_eq!(state.visible_bytes, bytes);
    // Las cuentas son las mismas que si nunca hubieran estado.
    let mut rest = Traffic::default();
    rest.ingest(Fixture::default().take_batch(7).split_off(2));
    assert_eq!((hosts, &state.apps), (rest.hosts, &rest.apps));
}

/// No se van siempre las primeras: las que se están mirando se quedan. La tabla se mueve lo que ocupaban
/// las que estaban por encima de lo que se ve.
#[test]
fn only_the_rows_above_the_view_move_it() {
    let rows = |ids: std::ops::Range<u64>| ids.map(|id| completed(id, 200)).collect();
    let mut state = Traffic::default();
    state.ingest(rows(0..10));
    // Se ve desde la fila 4.
    assert_eq!(state.forget(&[0, 2, 3, 4, 8], 4), 3);
    assert_eq!(state.visible, [1, 5, 6, 7, 9]);
    // Ni las que oculta el filtro ni las que no estaban.
    state.search("status:404");
    assert_eq!(state.forget(&[1, 2, 40], 5), 0);
    assert_eq!(state.len(), 4);
    // En el orden que sea.
    let mut state = Traffic::default();
    state.ingest(rows(0..10));
    assert_eq!(state.forget(&[9, 3, 4, 0], 4), 2);
}

/// Lo que no se puede abrir no se enseña, y lo que llegue de ello después no lo devuelve.
#[test]
fn discarded_rows_leave_a_paused_table_for_good() {
    let mut state = Traffic::default();
    state.ingest(vec![pending(0), completed(1, 200)]);
    state.toggle_pause(&mut Fixture::default());
    state.forget(&[0], 0);
    assert_eq!(state.visible, [1]);
    state.toggle_pause(&mut Fixture::default());
    state.ingest(vec![completed(0, 200)]);
    assert_eq!(state.visible, [1]);
}

fn pending(id: u64) -> UiExchangeSummary {
    UiExchangeSummary {
        id,
        status: None,
        millis: None,
        bytes: 0,
        state: ExchangeState::InProgress,
        ..Fixture::default().take_batch(1).remove(0)
    }
}

fn completed(id: u64, status: u16) -> UiExchangeSummary {
    UiExchangeSummary {
        status: Some(status),
        millis: Some(3),
        state: ExchangeState::Completed,
        ..pending(id)
    }
}

#[test]
fn updates_replace_the_row_and_reapply_the_filters() {
    let mut state = Traffic::default();
    state.search("status:4xx");
    state.ingest(vec![pending(0), pending(1), pending(2)]);
    assert!(state.visible.is_empty());
    state.ingest(vec![
        completed(2, 404),
        completed(0, 400),
        completed(1, 200),
    ]);
    assert_eq!(state.visible, [0, 2]);
    state.search("status:pending");
    assert!(state.visible.is_empty());
    state.search("");
    assert_eq!(state.len(), 3);
    // Un evento atrasado no devuelve a «en curso» una fila terminada.
    state.ingest(vec![pending(0)]);
    assert_eq!(state.row(0).unwrap().status, Some(400));
}

#[test]
fn paused_rows_finish_and_resync_includes_skipped_ones_once() {
    let mut source = Fixture::default();
    let mut state = Traffic::default();
    state.ingest(vec![pending(0)]);
    state.toggle_pause(&mut source);
    state.ingest(vec![pending(1), completed(0, 200)]);
    assert_eq!(state.visible, [0]);
    assert_eq!(state.row(0).unwrap().status, Some(200));
    state.toggle_pause(&mut source);
    // Como tras `Lagged`, que vuelve a entregar la lista entera.
    state.ingest(vec![completed(0, 200), completed(1, 200), pending(2)]);
    state.ingest(vec![completed(1, 200)]);
    assert_eq!(state.visible, [0, 1, 2]);
    assert_eq!(state.hosts.values().sum::<usize>(), 3);
}

#[test]
fn sources_protocol_and_webhooks_intersect_with_live_filters() {
    let mut state = sample();
    state.set_scope(Scope::App("node.exe".into()));
    state.protocol = Some("HTTP");
    state.only_hooks = true;
    state.refilter();
    assert!(!state.visible.is_empty());
    assert!(
        state
            .visible_rows()
            .all(|r| r.app.as_deref() == Some("node.exe")
                && r.protocol() == "HTTP"
                && r.webhook().is_some())
    );
    let bytes: usize = state.visible_rows().map(|r| r.bytes).sum();
    assert_eq!(state.visible_bytes, bytes);
    state.toggle_port("localhost:3000");
    assert!(state.visible_rows().all(|r| r.host != "localhost:3000"));
    state.clear();
    assert!(state.disabled.is_empty() && state.apps.is_empty() && state.hooks.is_empty());
    assert_eq!(state.visible_bytes, 0);
}

#[test]
fn comparison_uses_an_actual_matching_exchange() {
    let mut state = sample();
    state.select(8);
    let pair = state.comparison().unwrap();
    assert_eq!(pair.url(), state.selected().unwrap().url());
    assert_eq!(pair.status, Some(201));
    state.clear();
    assert!(state.comparison().is_none());
}

#[test]
fn comparison_needs_two_finished_responses() {
    let mut state = Traffic::default();
    state.ingest(vec![completed(0, 200), pending(1)]);
    state.select(0);
    assert!(state.comparison().is_none());
    state.select(1);
    assert!(state.comparison().is_none());
    state.ingest(vec![completed(1, 500)]);
    assert_eq!(state.comparison().unwrap().id, 0);
}

fn replay(id: u64, original: u64) -> UiExchangeSummary {
    UiExchangeSummary {
        replay_of: Some(original),
        ..completed(id, 200)
    }
}

/// Aunque respondan lo mismo: es lo que se quiere saber al repetir una petición.
#[test]
fn a_replay_and_its_original_are_compared_with_each_other() {
    let mut state = Traffic::default();
    state.ingest(vec![
        completed(0, 200),
        completed(1, 500),
        replay(2, 0),
        replay(3, 0),
    ]);
    // El original, con su último replay.
    for (selected, expected) in [(2, 0), (3, 0), (0, 3)] {
        state.select(selected);
        assert_eq!(state.comparison().unwrap().id, expected);
    }
    // Un replay que falla o que sigue en curso también se compara con su original.
    state.ingest(vec![UiExchangeSummary {
        replay_of: Some(0),
        ..pending(4)
    }]);
    state.select(4);
    assert_eq!(state.comparison().unwrap().id, 0);

    // Sin el original, como cualquier otra respuesta.
    state.forget(&[0], 0);
    state.select(3);
    assert_eq!(state.comparison().unwrap().id, 1);
}

#[test]
fn a_stream_is_not_compared_with_another_response() {
    let stream = UiExchangeSummary {
        stream: Some(StreamKind::ServerSentEvents),
        ..completed(1, 200)
    };
    let mut state = Traffic::default();
    state.ingest(vec![completed(0, 500), stream]);
    for id in [0, 1] {
        state.select(id);
        assert!(state.comparison().is_none());
    }
}

#[tokio::test]
async fn fixture_streams_have_messages_from_any_position() {
    let mut fixture = Fixture::default();
    for row in fixture.take_batch(40) {
        let all = fixture.stream_messages(&row, 0).await.unwrap().messages;
        assert_eq!(all.is_empty(), row.stream.is_none());
        let from = all.len() as u64 / 2;
        let rest = fixture.stream_messages(&row, from).await.unwrap().messages;
        assert_eq!(rest, all[all.len() / 2..]);
    }
}

#[test]
fn totals_follow_updates_and_discarded_rows() {
    let hook = |id, bytes, state| UiExchangeSummary {
        path: "/pagos?tienda=1".into(),
        from_webhook: true,
        bytes,
        state,
        ..pending(id)
    };
    let mut state = Traffic::default();
    state.ingest(vec![hook(0, 0, ExchangeState::InProgress)]);
    state.ingest(vec![hook(0, 70, ExchangeState::Completed)]);
    assert_eq!(state.visible_bytes, 70);
    assert_eq!(state.hooks["/pagos"], 1);
    state.ingest(vec![completed(1, 200), completed(2, 200)]);
    state.forget(&[0], 0);
    assert_eq!(state.visible_bytes, 0);
    assert!(state.hooks.is_empty());
    assert_eq!(state.apps.values().sum::<usize>(), 2);
    assert_eq!(state.domains.values().sum::<usize>(), 2);
}

fn hook(id: u64, path: &str) -> UiExchangeSummary {
    UiExchangeSummary {
        path: path.into(),
        from_webhook: true,
        ..completed(id, 200)
    }
}

/// Las que más reciben y la elegida, siempre en el mismo orden.
#[test]
fn listed_webhook_paths_are_limited() {
    let mut state = Traffic::default();
    let paths = (0..MAX_HOOKS as u64).map(|id| hook(id, &format!("/b/{id:03}")));
    state.ingest(paths.collect());
    let (listed, hidden) = state.listed_hooks();
    assert_eq!((listed.len(), hidden), (MAX_HOOKS, 0));

    state.ingest((100..200).map(|id| hook(id, &format!("/a/{id}"))).collect());
    state.ingest(vec![hook(200, "/z"), hook(201, "/z")]);
    state.set_scope(Scope::Hook("/b/007".into()));
    let (listed, hidden) = state.listed_hooks();
    assert_eq!((listed.len(), hidden), (MAX_HOOKS, 101));
    assert!(listed.is_sorted());
    assert!(listed.contains(&(&"/z".to_owned(), 2)));
    assert!(listed.contains(&(&"/b/007".to_owned(), 1)));
    // Las que no se listan se siguen contando y se encuentran al buscar.
    assert_eq!(state.hooks.len(), MAX_HOOKS + 101);
    state.set_scope(Scope::All);
    state.search("/a/150");
    assert_eq!(state.visible, [150]);
}

/// Si el usuario escribe otro nombre del receptor, no se sabe que va ahí hasta que conecta.
#[test]
fn a_replay_can_turn_out_to_be_a_webhook() {
    let mut state = Traffic::default();
    let started = UiExchangeSummary {
        path: "/pagos".into(),
        replay_of: Some(0),
        ..pending(1)
    };
    state.ingest(vec![started]);
    assert!(state.hooks.is_empty());
    state.ingest(vec![hook(1, "/pagos")]);
    assert_eq!(state.hooks["/pagos"], 1);
    state.ingest(vec![hook(2, "/otra")]);
    state.forget(&[1], 0);
    assert_eq!(state.hooks.keys().collect::<Vec<_>>(), ["/otra"]);
}

/// `OPTIONS *` pregunta por el servidor entero. Pegado al puerto, el `*` lo estropearía.
#[test]
fn a_request_for_the_whole_server_has_a_url_without_a_path() {
    let row = UiExchangeSummary {
        method: "OPTIONS".into(),
        scheme: "https".into(),
        host: "api.example:8443".into(),
        path: "*".into(),
        ..completed(0, 204)
    };
    assert_eq!(row.url(), "https://api.example:8443");
    let path = "/".into();
    let root = UiExchangeSummary { path, ..row };
    assert_eq!(root.url(), "https://api.example:8443/");
}

#[test]
fn loopback_addresses_share_the_local_port_but_keep_their_urls() {
    let mut traffic = Traffic::default();
    let hosts = [
        "localhost:3000",
        "127.0.0.1:3000",
        "[::1]:3000",
        "example.com:3000",
        "[::1]:5173",
    ];
    traffic.ingest(
        hosts
            .into_iter()
            .enumerate()
            .map(|(id, host)| UiExchangeSummary {
                host: host.into(),
                ..completed(id as u64, 200)
            })
            .collect(),
    );
    assert_eq!(traffic.hosts["localhost:3000"], 3);
    assert_eq!(traffic.hosts["localhost:5173"], 1);
    assert_eq!(traffic.domains["localhost"], 4);
    traffic.set_scope(Scope::Host("localhost:3000".into()));
    assert_eq!(traffic.visible, [0, 1, 2]);
    assert_eq!(traffic.row(1).unwrap().host, "127.0.0.1:3000");
    assert!(traffic.row(2).unwrap().url().contains("://[::1]:3000/"));
    traffic.toggle_port("localhost:3000");
    assert_eq!(traffic.visible, [3, 4]);
    traffic.ingest(vec![
        completed(5, 200),
        completed(6, 200),
        completed(7, 200),
    ]);
    traffic.forget(&[0, 1, 2], 0);
    assert_eq!(traffic.hosts.values().sum::<usize>(), 5);
    assert_eq!(traffic.hosts["localhost:3000"], 3);
    assert_eq!(traffic.visible, [3, 4]);
}
