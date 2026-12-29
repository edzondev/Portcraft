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
        assert!((400..500).contains(&row.status));
        assert!(row.path.contains("/orders"));
    }
    state.search("status:503");
    assert!(!state.visible.is_empty());
    assert!(state.visible_rows().all(|r| r.status == 503));
    state.search("method:get status:invalid");
    assert!(state.visible.is_empty());
    state.search("  ");
    assert_eq!(state.visible.len(), 10_000);
}

#[test]
fn host_includes_port_and_composes_with_error_filter() {
    let mut state = sample();
    state.set_host(Some("localhost:8787".into()));
    state.set_errors(true);
    assert!(!state.visible.is_empty());
    assert!(
        state
            .visible_rows()
            .all(|r| r.host == "localhost:8787" && r.status >= 400)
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
    state.select(usize::MAX);
    assert!(state.selected().is_none());
}

#[test]
fn pause_ignores_arrivals_clear_keeps_pause_and_resets_selection_and_hosts() {
    let mut source = Fixture::default();
    let mut state = Traffic::default();
    state.ingest(source.take_batch(3));
    state.select(1);
    state.toggle_pause();
    state.ingest(source.take_batch(2));
    assert_eq!(state.visible.len(), 3);
    state.clear();
    assert!(state.paused && state.visible.is_empty() && state.hosts.is_empty());
    assert!(state.selected().is_none());
    state.toggle_pause();
    state.ingest(source.take_batch(1));
    assert_eq!(state.visible_rows().next().unwrap().id, 6);
}

#[test]
fn preview_bounds_work_and_preserves_utf8() {
    let exact = "x".repeat(BODY_LIMIT);
    assert_eq!(preview(&exact), exact);
    let large = format!("{}🧪{}", &exact[1..], "y".repeat(2_000_000));
    let text = preview(&large);
    assert!(text.starts_with(&exact[1..]));
    assert!(text.contains("truncated"));
    assert!(text.len() < BODY_LIMIT + 100);
}

#[test]
fn fixture_has_large_json_and_server_errors() {
    let state = sample();
    let row = state.visible_rows().find(|r| r.bytes > 1_000_000).unwrap();
    let detail = Fixture::default().detail(row);
    assert_eq!(detail.response.body.len(), row.bytes);
    assert!(detail.response.body.starts_with('{'));
    assert!(state.visible_rows().any(|r| r.status >= 500));
}

#[test]
fn pasted_url_and_new_arrivals_share_the_same_filter() {
    let mut fixture = Fixture::default();
    let mut state = Traffic::default();
    state.ingest(fixture.take_batch(8));
    let url = state.row(7).unwrap().url();
    state.search(&url);
    assert_eq!(state.visible.len(), 1);
    state.ingest(fixture.take_batch(17));
    assert_eq!(state.visible.len(), 3);
    assert!(state.visible_rows().all(|row| row.url() == url));
}

#[test]
fn fixture_content_lengths_match_including_empty_responses() {
    let mut fixture = Fixture::default();
    for row in fixture.take_batch(100) {
        let detail = fixture.detail(&row);
        assert_eq!(detail.response.body.len(), row.bytes);
        for message in [detail.request, detail.response] {
            assert!(
                message
                    .headers
                    .contains(&format!("content-length: {}", message.body.len()))
            );
        }
    }
}
