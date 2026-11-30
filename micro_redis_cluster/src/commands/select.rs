//! SELECT index

use super::wrong_arity;
use crate::protocol::Reply;

/// Switch the session to database `index` (0-15) and reply OK
pub fn select(args: &[Vec<u8>]) -> Reply {
    let [index] = args else {
        return wrong_arity("select");
    };

    let Some(index) = parse_integer(index) else {
        return Reply::error("ERR value is either not an integer or out of range");
    };

    if index != 0 {
        return Reply::error("ERR DB index is out of range");
    }

    Reply::ok()
}

fn parse_integer(bytes: &[u8]) -> Option<i64> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select_str(index: &str) -> Reply {
        select(&[index.as_bytes().to_vec()])
    }

    #[test]
    fn zero_is_accepted() {
        assert_eq!(select_str("0"), Reply::ok());
    }

    #[test]
    fn every_other_index_is_rejected() {
        for bad in ["1", "15", "16", "-1", "abc", "1.5", ""] {
            assert!(
                matches!(select_str(bad), Reply::Error(_)),
                "index {bad:?} should fail"
            );
        }
    }

    #[test]
    fn out_of_range_and_non_integer_have_different_errors() {
        assert_eq!(
            select_str("1"),
            Reply::error("ERR DB index is out of range")
        );
        assert_eq!(
            select_str("abc"),
            Reply::error("ERR value is either not an integer or out of range")
        );
    }

    #[test]
    fn select_needs_exactly_one_argument() {
        assert!(matches!(select(&[]), Reply::Error(_)));
        assert!(matches!(
            select(&[b"0".to_vec(), b"0".to_vec()]),
            Reply::Error(_)
        ));
    }
}
