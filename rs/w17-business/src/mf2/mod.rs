//! The Unicode MessageFormat 2 runtime of w17's generated Rust.
//!
//! It formats messages the w17 build compiled (the specification's data
//! model, read from JSON with [`Message::from_json`]; no parser ships here)
//! with the CLDR plural rules w17 pins, byte-identical to the Go runtime
//! (`go/lib/mf2`) and the TypeScript one (`ts/mf2`): every runtime is held
//! to the same vectors (`testdata/mf2/vectors.json`).
//!
//! ```
//! use w17_business::mf2::{self, Bidi, Message};
//!
//! let m = Message::parse_json(r#"{"type":"message","declarations":[],
//!     "pattern":["Total ",{"type":"expression","arg":{"type":"variable","name":"n"},
//!     "function":{"type":"function","name":"number"}}]}"#).unwrap();
//! let (text, errors) = mf2::format(&m, "en", &[("n", 1234.5.into())], Bidi::None);
//! assert_eq!(text, "Total 1,234.5");
//! assert!(errors.is_empty());
//! ```

mod datetime;
mod decimal;
mod format;
mod functions;
mod model;
mod money;
mod numfmt;
mod plural;
mod values;
mod w17format;

pub use datetime::DateTimeValue;
pub use decimal::{Decimal, RoundingMode, is_number_literal};
pub use format::{Bidi, bidi_for, format, format_with};
pub use functions::{Call, Functions, Handler, Outcome, builtins, digit_option, numeric_operand};
pub use model::{
    Declaration, Expression, FunctionRef, Key, Markup, MarkupKind, Message, Operand, Part, Pattern,
    Variant,
};
pub use money::{CurrencyValue, Money};
pub use numfmt::NumberOptions;
pub use plural::{cldr_version, plural_category};
pub use values::{
    Arg, CustomValue, Direction, Error, ErrorType, NumberValue, StringValue, Value,
    locale_direction,
};
pub use w17format::CivilTime;

/// Unicode Normalization Form C, as the specification compares names and
/// keys.
pub(crate) fn nfc(s: &str) -> String {
    if s.is_ascii() {
        return s.to_string();
    }
    icu_normalizer::ComposingNormalizerBorrowed::new_nfc()
        .normalize(s)
        .into_owned()
}
