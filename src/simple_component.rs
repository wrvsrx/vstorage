// Copyright 2023-2026 Hugo Osvaldo Barrera
//
// SPDX-License-Identifier: EUPL-1.2

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

use log::warn;
use vparser::{ContentLine, ParamIter, Parser};

/// A simple component model that only cares about the basic structure.
///
/// Usable only to split components and other simple operations. This
/// is not a full parser and won't validate much beyond `BEGIN` and `END`
/// properly matching. The intent of this parser is not to be validating, but
/// to be very tolerant with inputs, so as to allow operating on somewhat
/// invalid inputs.
///
/// # Known Issues
///
/// Works only with iCalendar, not with vCard.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Component<'a> {
    kind: Cow<'a, str>,
    lines: Vec<ContentLine<'a>>,
    subcomponents: Vec<Component<'a>>,
    uid: Option<Cow<'a, str>>,
    // FIXME: the following fields only exist in mutual exclusion.
    /// TZID property value (for VTIMEZONE components only).
    tzid: Option<Cow<'a, str>>,
    /// TZIDs referenced by this component.
    // TODO: Vec should be more efficient; that the average size is < 1.
    referenced_tzids: HashSet<String>,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub(crate) enum ComponentError {
    #[error("unknown (or unimplemented) component: {0}")]
    UnknownComponent(String),
    #[error("found data after END of root component")]
    DataAfterEnd,
    #[error("reached end of file while parsing data")]
    UnexpectedEof,
    #[error("unbalanced BEGIN and END lines")]
    WrongEnd,
    #[error("END line had no matching BEGIN line")]
    EndWithoutBegin,
    #[error("found data after last END: line")]
    DataOutsideBeginEnd,
}

impl<'a> Component<'a> {
    fn new(kind: Cow<'a, str>) -> Self {
        Component {
            kind,
            lines: Vec::new(),
            subcomponents: Vec::new(),
            uid: None,
            tzid: None,
            referenced_tzids: HashSet::new(),
        }
    }

    /// Parse a component from a raw string input.
    pub(crate) fn parse(input: &str) -> Result<Component<'_>, ComponentError> {
        let mut stack = Vec::new();
        let mut current: Option<Component> = None;

        let mut parser = Parser::new(input);
        while let Some(line) = parser.next() {
            let name = line.name();
            if name == "BEGIN" {
                let new = Component::new(line.value());
                if let Some(previous) = current.replace(new) {
                    stack.push(previous);
                }
            } else if name == "END" {
                let ending = current.take().ok_or(ComponentError::EndWithoutBegin)?;
                if line.value() != ending.kind {
                    return Err(ComponentError::WrongEnd);
                }
                match stack.pop() {
                    Some(mut previous) => {
                        previous.subcomponents.push(ending);
                        current = Some(previous);
                    }
                    None => {
                        return if parser.next().is_some_and(|line| !line.raw().is_empty()) {
                            Err(ComponentError::DataAfterEnd)
                        } else {
                            Ok(ending)
                        };
                    }
                }
            } else if let Some(ref mut current) = current {
                if name == "UID" {
                    current.uid = Some(line.value());
                } else if name == "TZID" {
                    current.tzid = Some(line.value());
                } else {
                    for param in ParamIter::new(&line.params()) {
                        if param.name() == "TZID" {
                            current
                                .referenced_tzids
                                .insert(normalize_tzid(param.value()));
                        }
                    }
                }

                current.lines.push(line);
            } else {
                return Err(ComponentError::DataOutsideBeginEnd);
            }
        }

        Err(ComponentError::UnexpectedEof)
    }
}

/// Normalize a TZID value for case-insensitive comparison.
///
/// Strips surrounding quotes if present and converts to lowercase.
fn normalize_tzid(value: &str) -> String {
    // FIXME: this ends up rewriting MOST names, since they're typically mixed case.
    let stripped = if value.starts_with('"') && value.ends_with('"') && value.len() >= 2 {
        &value[1..value.len() - 1]
    } else {
        value
    };
    stripped.to_lowercase()
}

/// Accumulate referenced TZIDs from a component and all its subcomponents.
fn accumulate_referenced_tzids(component: &Component<'_>, into: &mut HashSet<String>) {
    into.extend(component.referenced_tzids.iter().cloned());
    for sub in &component.subcomponents {
        accumulate_referenced_tzids(sub, into);
    }
}

impl<'a> Component<'a> {
    // Breaks up a component collection into individual components.
    //
    // For a calendar with multiple `VEVENT`s and `VTIMEZONE`, it will return individual `VEVENT`
    // with the relevant `VTIMEZONE` components copied into each one, making them fully standalone.
    pub(crate) fn into_split_collection(
        self: Component<'a>,
    ) -> Result<Vec<Component<'a>>, ComponentError> {
        let mut timezones: HashMap<String, Component<'a>> = HashMap::new();
        let mut items_with_uid = HashMap::new();
        let mut items_without_uid = Vec::new();

        self.split_inner(&mut timezones, &mut items_with_uid, &mut items_without_uid)?;

        let items_with_timezones = items_with_uid
            .into_values()
            .map(|mut calendar| {
                for tzid in &calendar.referenced_tzids {
                    if let Some(tz) = timezones.get(tzid) {
                        calendar.subcomponents.push(tz.clone());
                    } else {
                        warn!("Component references non-existent TZID: {tzid}");
                    }
                }
                calendar
            })
            .collect();

        Ok(items_with_timezones)
    }

    /// Split components inside this one recursively.
    ///
    /// Subcomponents are split into three groups:
    ///
    /// - `timezones`: `VTIMEZONE`, indexed by normalized TZID.
    /// - `items`: items with a UID (which is the key for the `HashMap`).
    /// - `without_uid`: items which are missing a UID.
    ///
    /// Both `items` and `without_uid` are free-standing items for calendar [`Collection`]s.
    ///
    /// Calendar components will be put inside their own wrapper (e.g.: a `VEVENT` will be wrapped
    /// inside its own `VCALENDAR`).
    ///
    /// [`Collection`]: crate::base::Collection
    fn split_inner(
        self: Component<'a>,
        timezones: &mut HashMap<String, Component<'a>>,
        items: &mut HashMap<Cow<'a, str>, Component<'a>>,
        without_uid: &mut Vec<Component<'a>>,
    ) -> Result<(), ComponentError> {
        match self.kind.as_ref() {
            "VTIMEZONE" => match &self.tzid {
                Some(tzid) => {
                    let key = normalize_tzid(tzid);
                    timezones.insert(key, self);
                }
                None => {
                    warn!("VTIMEZONE component has no TZID property");
                }
            },
            "VTODO" | "VJOURNAL" | "VEVENT" => match &self.uid {
                Some(uid) => {
                    let calendar = items
                        .entry(uid.clone())
                        .or_insert_with(|| Component::new(Cow::Borrowed("VCALENDAR")));
                    accumulate_referenced_tzids(&self, &mut calendar.referenced_tzids);
                    calendar.subcomponents.push(self);
                }
                None => {
                    without_uid.push(self);
                }
            },
            "VCALENDAR" => {
                for component in self.subcomponents {
                    component.split_inner(timezones, items, without_uid)?;
                }
            }
            kind => return Err(ComponentError::UnknownComponent(kind.to_string())),
        }

        Ok(())
    }
}

impl std::fmt::Display for Component<'_> {
    /// Write a fully encoded representation of this item.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BEGIN:{}\r\n", self.kind)?;
        for line in &self.lines {
            write!(f, "{}\r\n", line.raw())?;
        }
        for component in &self.subcomponents {
            write!(f, "{component}")?;
        }
        write!(f, "END:{}\r\n", self.kind)
    }
}

#[cfg(test)]
mod test {
    use std::{borrow::Cow, collections::HashSet};

    use crate::simple_component::ComponentError;

    #[test]
    fn test_parse_and_split_collection() {
        use super::Component;

        let calendar = vec![
            "BEGIN:VCALENDAR",
            "BEGIN:VTIMEZONE",
            "TZID:Europe/Rome",
            "X-LIC-LOCATION:Europe/Rome",
            "BEGIN:DAYLIGHT",
            "TZOFFSETFROM:+0100",
            "TZOFFSETTO:+0200",
            "TZNAME:CEST",
            "DTSTART:19700329T020000",
            "RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=3",
            "END:DAYLIGHT",
            "BEGIN:STANDARD",
            "TZOFFSETFROM:+0200",
            "TZOFFSETTO:+0100",
            "TZNAME:CET",
            "DTSTART:19701025T030000",
            "RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10",
            "END:STANDARD",
            "END:VTIMEZONE",
            "BEGIN:VEVENT",
            "DTSTART:19970714T170000Z",
            "DTEND:19970715T035959Z",
            "SUMMARY:Bastille Day Party",
            "X-SOMETHING:r",
            "UID:11bb6bed-c29b-4999-a627-12dee35f8395",
            "END:VEVENT",
            "BEGIN:VEVENT",
            "DTSTART:19970714T170000Z",
            "DTEND:19970715T035959Z",
            "SUMMARY:Bastille Day Party (copy)",
            "X-SOMETHING:s",
            "UID:b8d52b8b-dd6b-4ef9-9249-0ad7c28f9e5a",
            "END:VEVENT",
            "END:VCALENDAR",
        ]
        .join("\r\n");

        let component = Component::parse(&calendar).unwrap();
        assert_eq!(component.kind, Cow::Borrowed("VCALENDAR"));

        let serialised_split = Component::into_split_collection(component)
            .unwrap()
            .iter()
            .map(Component::to_string)
            .collect::<Vec<_>>();

        let expected_first = [
            "BEGIN:VCALENDAR",
            "BEGIN:VEVENT",
            "DTSTART:19970714T170000Z",
            "DTEND:19970715T035959Z",
            "SUMMARY:Bastille Day Party (copy)",
            "X-SOMETHING:s",
            "UID:b8d52b8b-dd6b-4ef9-9249-0ad7c28f9e5a",
            "END:VEVENT",
            "END:VCALENDAR",
            "",
        ]
        .join("\r\n");
        let expected_second = [
            "BEGIN:VCALENDAR",
            "BEGIN:VEVENT",
            "DTSTART:19970714T170000Z",
            "DTEND:19970715T035959Z",
            "SUMMARY:Bastille Day Party",
            "X-SOMETHING:r",
            "UID:11bb6bed-c29b-4999-a627-12dee35f8395",
            "END:VEVENT",
            "END:VCALENDAR",
            "",
        ]
        .join("\r\n");

        // Comparing like this since the order is not deterministic.
        assert!(serialised_split.iter().any(|c| **c == expected_first));
        assert!(serialised_split.iter().any(|c| **c == expected_second));
    }

    #[test]
    fn test_missing_end() {
        use super::Component;

        let calendar = [
            "BEGIN:VCALENDAR",
            "BEGIN:VTIMEZONE",
            "TZID:Europe/Rome",
            "END:VTIMEZONE",
            "BEGIN:VEVENT",
            "SUMMARY:This event is probably invalid due to missing fields",
            "UID:11bb6bed-c29b-4999-a627-12dee35f8395",
            "END:VEVENT",
        ]
        .join("\r\n");

        assert_eq!(
            Component::parse(&calendar),
            Err(ComponentError::UnexpectedEof)
        );
    }

    #[test]
    fn test_unknown_kind() {
        use super::Component;

        let calendar = [
            "BEGIN:VCALENDAR",
            "BEGIN:VTIMEZONE",
            "TZID:Europe/Rome",
            "END:VTIMEZONE",
            "BEGIN:VEVENT",
            "SUMMARY:This event is probably invalid due to missing fields",
            "UID:11bb6bed-c29b-4999-a627-12dee35f8395",
            "END:VEVENT",
            "BEGIN:VAUTOMOBILE",
            "END:VAUTOMOBILE",
            "END:VCALENDAR",
        ]
        .join("\r\n");

        assert_eq!(
            Component::parse(&calendar).unwrap().into_split_collection(),
            Err(ComponentError::UnknownComponent("VAUTOMOBILE".to_string()))
        );
    }

    #[test]
    fn test_multiline_uid() {
        use super::Component;

        let calendar = [
            "BEGIN:VCALENDAR",
            "BEGIN:VTIMEZONE",
            "TZID:Europe/Rome",
            "END:VTIMEZONE",
            "BEGIN:VEVENT",
            "SUMMARY:This event is probably invalid due to missing fields",
            "UID:horrible-",
            " example",
            "END:VEVENT",
            "END:VCALENDAR",
        ]
        .join("\r\n");

        let calendar = Component::parse(&calendar)
            .unwrap()
            .into_split_collection()
            .unwrap()
            .pop()
            .unwrap();

        assert_eq!(
            calendar.subcomponents[0].uid.as_ref().unwrap(),
            "horrible-example"
        );
    }

    #[test]
    fn test_splitting_and_including_tzid() {
        use super::Component;

        // Dummy data with minimal fields to match splitting logic.
        let calendar = [
            "BEGIN:VCALENDAR",
            "BEGIN:VTIMEZONE",
            "TZID:Europe/Rome",
            "END:VTIMEZONE",
            "BEGIN:VTIMEZONE",
            "TZID:America/New_York",
            "END:VTIMEZONE",
            "BEGIN:VTIMEZONE",
            "TZID:Pacific/Honolulu", // Unused.
            "END:VTIMEZONE",
            "BEGIN:VEVENT",
            "DTSTART;TZID=Europe/Rome:19970714T170000", // Unquoted TZID.
            "UID:event-unquoted",
            "END:VEVENT",
            "BEGIN:VEVENT",
            "DTSTART;TZID=\"America/New_York\":19970714T170000", // Quoted TZID.
            "UID:event-quoted",
            "END:VEVENT",
            "BEGIN:VEVENT",
            "DTSTART;TZID=Europe/Rome:19970714T090000",
            "DTEND;TZID=\"America/New_York\":19970714T170000", // References both.
            "UID:event-both",
            "END:VEVENT",
            "END:VCALENDAR",
        ]
        .join("\r\n");

        let components = Component::parse(&calendar)
            .unwrap()
            .into_split_collection()
            .unwrap();

        // event-unquoted should only have Europe/Rome.
        let tzids_unquoted: Vec<_> = components
            .iter()
            .find(|c| {
                c.subcomponents
                    .iter()
                    .any(|s| s.uid.as_deref() == Some("event-unquoted"))
            })
            .unwrap()
            .subcomponents
            .iter()
            .filter_map(|c| c.tzid.as_deref())
            .collect();
        assert_eq!(tzids_unquoted, vec!["Europe/Rome"]);

        // event-quoted should only have America/New_York.
        let tzids_quoted: Vec<_> = components
            .iter()
            .find(|c| {
                c.subcomponents
                    .iter()
                    .any(|s| s.uid.as_deref() == Some("event-quoted"))
            })
            .unwrap()
            .subcomponents
            .iter()
            .filter_map(|c| c.tzid.as_deref())
            .collect();
        assert_eq!(tzids_quoted, vec!["America/New_York"]);

        // event-both should have both Europe/Rome and America/New_York.
        let tzids_both: HashSet<_> = components
            .iter()
            .find(|c| {
                c.subcomponents
                    .iter()
                    .any(|s| s.uid.as_deref() == Some("event-both"))
            })
            .unwrap()
            .subcomponents
            .iter()
            .filter_map(|c| c.tzid.as_deref())
            .collect();
        assert!(tzids_both.contains("Europe/Rome"));
        assert!(tzids_both.contains("America/New_York"));
        assert_eq!(tzids_both.len(), 2);

        // Verify unused timezone never appears in any output.
        for component in &components {
            assert!(!component.to_string().contains("Pacific/Honolulu"));
        }
    }
}
