//! Select the parts of a custom persona that belong in a chat message.
//! The classifier can only nominate existing clauses. It cannot supply text.

use std::sync::LazyLock;

use regex::Regex;
use serde::Deserialize;

static BOUNDARY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)([.!?;…])\s+|\n+|(?:,\s*|\s+и\s+|\s+and\s+)(дописывай|допиши|приписывай|припиши|завершай|заверши|описывай|опиши|добавляй|добавь|поясняй|поясни|заканчивай|закончи|подписывай|подпиши|указывай|append|describe|add)\b")
        .expect("valid persona clause boundary")
});
static DIRECTIVE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(дописывай|допиши|приписывай|припиши|пиши|напиши|описывай|опиши|показывай|разыгрывай|добавляй|добавь|оставляй|вставляй|указывай|объясняй|отмечай|подписывай|подпиши|заканчивай|закончи|завершай|заверши|сопровождай|передавай|поясняй|поясни|append|describe|write|add|end|include|narrate|sign)\b")
        .expect("valid persona directive")
});
static NEGATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(не|нет|без|никак\w*|никогда|запре\w*|избегай|нельзя|no|never|not|don't|avoid|without)\b")
        .expect("valid persona negation")
});
// A narrow fallback for explicit instructions when the classifier is unavailable.
static STAGE_DIRECTION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(сценическ\w* ремарк\w*|свои (действия|жесты)|своего жеста|что (ты делаешь|делает персонаж)|действием в скобках|черту (роли|персонажа)|как (именно )?(проявилась твоя роль|ты передала характер)|stage directions?|your (gestures|actions))\b")
        .expect("valid stage direction")
});

struct Clause<'a> {
    separator: &'a str,
    text: &'a str,
    directive: bool,
}

/// The numbering is stable for the lifetime of one classification request.
pub struct PersonaClauses<'a> {
    clauses: Vec<Clause<'a>>,
}

impl<'a> PersonaClauses<'a> {
    #[must_use]
    pub fn new(source: &'a str) -> Self {
        let source = source.trim();
        let mut clauses = Vec::new();
        let mut start = 0;
        let mut separator = "";
        let mut push = |separator, text: &'a str| {
            if !text.is_empty() {
                clauses.push(Clause {
                    separator,
                    text,
                    directive: DIRECTIVE.is_match(text) && !NEGATION.is_match(text),
                });
            }
        };
        for caps in BOUNDARY.captures_iter(source) {
            let boundary = caps.get(0).expect("a match includes the full boundary");
            let end = caps.get(1).map_or(boundary.start(), |m| m.end());
            push(separator, &source[start..end]);
            start = caps.get(2).map_or(boundary.end(), |m| m.start());
            separator = &source[end..start];
        }
        push(separator, &source[start..]);
        Self { clauses }
    }

    #[must_use]
    pub fn needs_review(&self) -> bool {
        self.clauses.iter().any(|c| c.directive)
    }

    #[must_use]
    pub fn numbered(&self) -> String {
        self.clauses
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{}. {}", i + 1, c.text))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Reject the whole vote if any index is invalid. No partial edits on malformed output.
    #[must_use]
    pub fn project(&self, vote: &str) -> Option<String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Vote {
            drop: Vec<usize>,
        }

        let json = vote
            .trim()
            .trim_start_matches("```json")
            .trim_start_matches("```")
            .trim_end_matches("```")
            .trim();
        let Vote { drop } = serde_json::from_str(json).ok()?;
        if drop.iter().any(|&id| id == 0 || id > self.clauses.len()) {
            return None;
        }
        Some(self.retain_voice(|id, _| drop.contains(&id)))
    }

    #[must_use]
    pub fn fallback(&self) -> String {
        self.retain_voice(|_, text| STAGE_DIRECTION.is_match(text))
    }

    fn retain_voice(&self, remove: impl Fn(usize, &str) -> bool) -> String {
        let mut out = String::new();
        for (i, c) in self.clauses.iter().enumerate() {
            if c.directive && remove(i + 1, c.text) {
                // Keep the sentence break when removing the second half of a compound instruction.
                if !out.is_empty()
                    && !c.separator.trim().is_empty()
                    && let Some(mark @ ('.' | '!' | '?' | ';' | '…')) = c.text.chars().last()
                    && !out.ends_with(['.', '!', '?', ';', '…', '\n'])
                {
                    out.push(mark);
                }
                continue;
            }
            if !out.is_empty() {
                out.push_str(c.separator);
            }
            out.push_str(c.text);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_style_but_not_stage_directions() {
        let clauses = PersonaClauses::new(
            "Ты механик. Пиши коротко и приписывай курсивом действия механика.",
        );
        assert_eq!(
            clauses.numbered(),
            "1. Ты механик.\n2. Пиши коротко\n3. приписывай курсивом действия механика."
        );
        assert_eq!(
            clauses.project("```json\n{\"drop\":[3]}\n```").as_deref(),
            Some("Ты механик. Пиши коротко.")
        );
        let only = PersonaClauses::new("Всегда описывай свои действия в скобках.");
        assert_eq!(only.project(r#"{"drop":[1]}"#).as_deref(), Some(""));
        assert_eq!(only.fallback(), "");
    }

    #[test]
    fn keeps_separate_instructions_when_review_times_out() {
        let clauses = PersonaClauses::new(
            "Пиши кратко и опиши свои жесты. Говори на вы.\nПоясни в скобках, как ты передала характер.",
        );
        assert_eq!(clauses.fallback(), "Пиши кратко. Говори на вы.");
        let signature = PersonaClauses::new("Подпиши ответ строкой «Волк скрылся в тумане».");
        assert_eq!(signature.project(r#"{"drop":[1]}"#).as_deref(), Some(""));
    }

    #[test]
    fn preserves_biography_negation_and_unrelated_formatting() {
        let text = "Ты носишь очки.\nНе описывай свои действия.  Указывай перевод в скобках.";
        let clauses = PersonaClauses::new(text);
        assert!(clauses.needs_review());
        assert_eq!(clauses.project(r#"{"drop":[1,2]}"#).as_deref(), Some(text));
        assert_eq!(clauses.fallback(), text);
        assert!(
            !PersonaClauses::new("Ворчливый дед. Никаких сцен и описаний своих действий.")
                .needs_review()
        );
        for malformed in [
            r#"{"drop":[1,4]}"#,
            r#"{"drop":[0]}"#,
            r#"{"drop":["3"]}"#,
            "hello",
        ] {
            assert!(clauses.project(malformed).is_none());
        }
    }
}
