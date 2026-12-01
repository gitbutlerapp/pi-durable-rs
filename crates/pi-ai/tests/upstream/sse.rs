//! Port of packages/ai/test/sse.test.ts at upstream 0b251093e.

use pi_ai::utils::sse::{ServerSentEvent, SseDecoder};

fn decode(bytes: &[u8], chunk_size: usize) -> Vec<ServerSentEvent> {
    let mut decoder = SseDecoder::new();
    let mut events = Vec::new();
    for chunk in bytes.chunks(chunk_size) {
        events.extend(decoder.push(chunk));
    }
    events.extend(decoder.end());
    events
}

fn event(event: Option<&str>, data: &str, raw: &[&str]) -> ServerSentEvent {
    ServerSentEvent {
        event: event.map(str::to_owned),
        data: data.to_owned(),
        raw: raw.iter().map(|line| (*line).to_owned()).collect(),
    }
}

mod ssedecoder {
    use super::*;

    #[test]
    fn gives_the_same_events_for_every_chunking_and_line_ending() {
        for separator in ["\n", "\r\n", "\r"] {
            let text = [
                ": keepalive",
                "event: delta",
                "data: {\"a\":",
                "data:  \"é\"}",
                "",
                "data: tail",
            ]
            .join(separator);
            let bytes = text.as_bytes();
            for chunk_size in 1..=bytes.len() {
                assert_eq!(
                    decode(bytes, chunk_size),
                    vec![
                        event(
                            Some("delta"),
                            "{\"a\":\n \"é\"}",
                            &[
                                ": keepalive",
                                "event: delta",
                                "data: {\"a\":",
                                "data:  \"é\"}"
                            ],
                        ),
                        event(None, "tail", &["data: tail"]),
                    ],
                    "separator {separator:?}, chunk size {chunk_size}"
                );
            }
        }
    }

    #[test]
    fn does_not_end_an_event_at_a_crlf_split_across_chunks() {
        let mut decoder = SseDecoder::new();
        assert_eq!(decoder.push(b"data: a\r"), vec![]);
        assert_eq!(
            decoder.push(b"\ndata: b\r\n\r\n"),
            vec![event(None, "a\nb", &["data: a", "data: b"])]
        );
    }

    #[test]
    fn does_not_carry_an_empty_event_name_into_the_next_event() {
        let mut decoder = SseDecoder::new();
        assert_eq!(
            decoder.push(b"event:\n\ndata: x\n\n"),
            vec![event(None, "x", &["data: x"])]
        );
    }

    #[test]
    fn drops_comment_lines_of_events_without_data() {
        let mut decoder = SseDecoder::new();
        assert_eq!(
            decoder.push(b": ping\n\ndata: x\n\n"),
            vec![event(None, "x", &["data: x"])]
        );
    }
}
