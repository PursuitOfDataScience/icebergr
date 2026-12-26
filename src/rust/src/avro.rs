//! Reading manifests whose field names Avro itself would not allow.
//!
//! A manifest stores the partition values of each file as an Avro record, one
//! field per partition field and named after it. Avro allows only ASCII letters,
//! digits and `_` in such a name, and apache-avro refuses to read a file that has
//! any other. Two kinds of table do:
//!
//! * Java and PyIceberg count every letter as a letter, so where Spark partitioned
//!   a table by `événement`, that is the name in its manifests.
//! * icebergr 0.3.0 wrote names as they were, so a table it partitioned by
//!   `Petal.Width` could not be read again after the first append.
//!
//! The values are intact in both, and iceberg-rust finds them by field id rather
//! than by name. So a name is not checked when a manifest is read. What gets
//! written does follow Avro's rules, because iceberg-rust escapes names the way
//! Java does.

use apache_avro::AvroResult;
use apache_avro::validator::{RecordFieldNameValidator, set_record_field_name_validator};

struct AnyName;

impl RecordFieldNameValidator for AnyName {
    fn validate(&self, _name: &str) -> AvroResult<()> {
        Ok(())
    }
}

/// Accept every field name from here on. apache-avro settles this once per
/// process, with the first schema it parses, so this has to come before that.
pub fn accept_any_field_name() {
    // An error says that it is settled already, by an earlier call to this.
    let _ = set_record_field_name_validator(Box::new(AnyName));
}

#[cfg(test)]
mod tests {
    use super::accept_any_field_name;

    #[test]
    fn names_avro_does_not_allow_can_be_read() {
        accept_any_field_name();
        for name in ["événement", "Petal.Width", "event-type", "9col", "a b"] {
            let schema = format!(
                r#"{{"type":"record","name":"r102","fields":[{{"name":"{name}","type":"int"}}]}}"#
            );
            assert!(
                apache_avro::Schema::parse_str(&schema).is_ok(),
                "{name} was refused"
            );
        }
    }
}
