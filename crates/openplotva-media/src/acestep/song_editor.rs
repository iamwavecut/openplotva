//! Constrain the literary editor to simultaneous replacements of generated lines.
use std::collections::BTreeMap;

use openplotva_prompts::{PromptError, PromptMessage, PromptStore};
use serde::Deserialize;
use serde_json::json;

use super::{
    AceStepError, SONG_MAX_FOREIGN_LINE_SHARE, SongPromptRequest, SongPromptResult,
    SongPromptTerminatorDefinition, canonicalize_song_lyrics, foreign_script_line_share,
    lyrics_copied_from_request, lyrics_script_matches_language, section_marker,
};

pub const REJECTION: &str = "song lyrics failed editorial review";
pub const TEMPERATURE: f64 = 0.15;
/// A list of line edits needs less room than a full production brief.
/// Limit the delay before fallback if generation enters a repetition loop.
pub const MAX_OUTPUT_TOKENS: i32 = 3072;

#[derive(Deserialize)]
pub struct Review {
    #[serde(rename = "audit")]
    _audit: String,
    edits: Vec<LineEdit>,
    language_ok: bool,
    verse_ok: bool,
}

#[derive(Deserialize)]
struct LineEdit {
    original: String,
    replacement: String,
}

#[must_use]
pub fn definition() -> SongPromptTerminatorDefinition {
    SongPromptTerminatorDefinition {
        name: "song_editor",
        description: "Return line corrections and the two verdicts for the corrected lyrics.",
        input_schema: json!({
            "type": "object",
            "properties": {
                "audit": {"type": "string"},
                "edits": {"type": "array", "items": {
                    "type": "object",
                    "properties": {
                        "original": {"type": "string"},
                        "replacement": {"type": "string"}
                    },
                    "required": ["original", "replacement"]
                }},
                "language_ok": {"type": "boolean"},
                "verse_ok": {"type": "boolean"}
            },
            "required": ["audit", "edits", "language_ok", "verse_ok"]
        }),
    }
}

// Vowel counts describe cadence, not stress. Skip lines with unknown pronunciation.
fn syllables(line: &str) -> Option<usize> {
    if line.chars().any(|c| c.is_ascii_alphanumeric()) {
        return None;
    }
    let count = line
        .chars()
        .filter(|c| "аеёиоуыэюяАЕЁИОУЫЭЮЯ".contains(*c))
        .count();
    (count > 0).then_some(count)
}

fn sung_sections(lyrics: &str) -> impl Iterator<Item = &str> {
    lyrics
        .split("\n\n")
        .filter_map(|section| section.split_once('\n').map(|(_, lines)| lines))
}

fn counts(lines: &str) -> Option<Vec<usize>> {
    lines.lines().map(syllables).collect()
}

fn breaks_regular_cadence(before: &str, after: &str) -> bool {
    sung_sections(before)
        .zip(sung_sections(after))
        .any(|(old, new)| {
            let Some(pattern) = counts(old) else {
                return false;
            };
            pattern.len() >= 4
                && pattern[0].abs_diff(pattern[1]) <= 1
                && pattern
                    .iter()
                    .enumerate()
                    .all(|(i, n)| *n == pattern[i % 2])
                && counts(new).is_some_and(|edited| edited != pattern)
        })
}

pub fn messages(
    store: Option<&PromptStore>,
    request: &SongPromptRequest,
    draft: &SongPromptResult,
) -> Result<Option<Vec<PromptMessage>>, PromptError> {
    if request.has_lyrics_override
        || draft.is_instrumental()
        || lyrics_copied_from_request(&draft.lyrics, &request.request_text)
    {
        return Ok(None);
    }
    let mut hints = Vec::new();
    if draft.vocal_language == "ru" {
        for lines in sung_sections(&draft.lyrics) {
            hints.push(
                lines
                    .lines()
                    .map(|line| syllables(line).map_or_else(|| "?".to_owned(), |n| n.to_string()))
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
    }
    let data = json!({
        "syllables": hints.join(" / "),
        "request": request.request_text,
        "topic": draft.topic,
        "title": draft.title,
        "genre": draft.brief["genre"],
        "language": draft.vocal_language,
        "lyrics": draft.lyrics,
    });
    let name = "music/song_editor";
    match store {
        Some(store) => store.render_messages(name, &data),
        None => openplotva_prompts::render_messages(name, &data),
    }
    .map(Some)
}

fn reject(reason: &str) -> AceStepError {
    AceStepError::InvalidResponse(format!("{REJECTION}: {reason}"))
}

pub fn apply(
    mut draft: SongPromptResult,
    request: &SongPromptRequest,
    review: Review,
) -> Result<SongPromptResult, AceStepError> {
    if !review.language_ok || !review.verse_ok {
        return Err(reject("unresolved language or verse defect"));
    }
    if review.edits.is_empty() {
        return Ok(draft);
    }
    let mut edits = BTreeMap::new();
    for edit in &review.edits {
        let line = edit.original.as_str();
        let replacement = edit.replacement.trim();
        if line == replacement {
            continue;
        }
        if line.is_empty()
            || section_marker(line).is_some()
            || !draft.lyrics.lines().any(|old| old == line)
            || lyrics_copied_from_request(line, &request.request_text)
            || replacement.is_empty()
            || replacement.contains(['\n', '\r', '[', ']'])
            || edits
                .insert(line, replacement)
                .is_some_and(|prior| prior != replacement)
        {
            return Err(reject("invalid or protected line"));
        }
    }
    // A repeated hook gets the same edit every time. Never chain replacements.
    let text = draft
        .lyrics
        .lines()
        .map(|line| edits.get(line).copied().unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");
    let corrected = canonicalize_song_lyrics(&text);
    if corrected.text != text
        || !lyrics_script_matches_language(&text, &draft.vocal_language)
        || foreign_script_line_share(&text, &draft.vocal_language) > SONG_MAX_FOREIGN_LINE_SHARE
    {
        return Err(reject("invalid structure or language"));
    }
    if draft.vocal_language == "ru" && breaks_regular_cadence(&draft.lyrics, &text) {
        return Err(reject("edit breaks regular syllable pattern"));
    }
    draft.lyrics = text;
    draft.brief["lyrics"] = json!(draft.lyrics);
    Ok(draft)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINE: &str = "Я стою перед тебя,";
    const FIX: &str = "Я стою перед тобой,";

    fn draft() -> SongPromptResult {
        let hook =
            format!("{LINE}\nТы зовёшь меня домой.\nЯ смотрю в твои глаза,\nПо щеке бежит слеза.");
        SongPromptResult {
            lyrics: format!("[Chorus]\n{hook}\n\n[Bridge]\n\n[Chorus - Full Band]\n{hook}"),
            vocal_language: "ru".to_owned(),
            brief: json!({"genre":"pop"}),
            ..Default::default()
        }
    }

    fn review(original: &str, replacement: &str) -> Review {
        Review {
            _audit: "я — стою".to_owned(),
            edits: vec![LineEdit {
                original: original.to_owned(),
                replacement: replacement.to_owned(),
            }],
            language_ok: true,
            verse_ok: true,
        }
    }

    #[test]
    fn editor_uses_real_template_and_preserves_every_hook() -> Result<(), Box<dyn std::error::Error>>
    {
        let request = SongPromptRequest::default();
        let turns = messages(None, &request, &draft())?.expect("generated lyrics");
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].role, "system");
        assert_eq!(turns[1].role, "user");
        assert!(turns[1].content.contains("7,7,7,7 / 7,7,7,7"));
        let mut repeated = review(LINE, FIX);
        repeated.edits.extend(review(LINE, FIX).edits);
        let edited = apply(draft(), &request, repeated)?;
        assert_eq!(edited.lyrics, draft().lyrics.replace(LINE, FIX));
        assert_eq!(edited.brief["lyrics"], edited.lyrics);
        assert_eq!(edited.brief["genre"], "pop");
        let schema: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tools/prompt-eval/schemas/song_editor.json"
        ))?;
        assert_eq!(definition().input_schema, schema);
        Ok(())
    }

    #[test]
    fn editor_bypasses_instrumentals_overrides_and_quoted_lyrics() -> Result<(), PromptError> {
        let mut request = SongPromptRequest::default();
        assert!(messages(None, &request, &SongPromptResult::default())?.is_none());
        request.has_lyrics_override = true;
        assert!(messages(None, &request, &draft())?.is_none());
        request.has_lyrics_override = false;
        request.request_text = format!(
            "Спой «{}»",
            draft()
                .lyrics
                .lines()
                .filter(|l| !l.starts_with('['))
                .collect::<Vec<_>>()
                .join(" ")
                .trim()
        );
        assert!(messages(None, &request, &draft())?.is_none());
        request.request_text = format!("Оставь строку «{LINE}»");
        assert!(apply(draft(), &request, review(LINE, FIX)).is_err());
        Ok(())
    }

    #[test]
    fn rejected_edits_trigger_routing_instead_of_sending_the_draft() {
        let mut grammar = review(LINE, FIX);
        grammar.language_ok = false;
        let mut verse = review(LINE, FIX);
        verse.verse_ok = false;
        let mut duplicate = review(LINE, FIX);
        duplicate.edits.extend(review(LINE, "Другой текст").edits);
        for bad in [
            grammar,
            verse,
            duplicate,
            review("missing", FIX),
            review("[Chorus]", FIX),
            review(LINE, "[Outro]"),
            review(LINE, "Ты\nЯ"),
            review(LINE, "I am here"),
            review(LINE, "Я сейчас стою перед тобой,"),
        ] {
            let error =
                apply(draft(), &SongPromptRequest::default(), bad).expect_err("unsafe edit");
            assert!(super::super::is_invalid_song_material_message(
                &error.to_string()
            ));
        }
    }

    #[test]
    fn cadence_allows_alternating_endings_and_repairs_to_irregular_lines() {
        let verse = "[Verse 1]\nУ перрона дремлют ели,\nСнег ложится на стекло.\nМы проститься не успели,\nВсё метелью замело.";
        let broken = verse.replace("ложится", "тихо ложится");
        assert!(breaks_regular_cadence(verse, &broken));
        assert!(!breaks_regular_cadence(&broken, verse));
    }
}
