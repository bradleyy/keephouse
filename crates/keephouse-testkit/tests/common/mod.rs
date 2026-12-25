//! What a real ClickHouse makes of parameter values. `tests/sim.rs` checks that the simulator makes
//! the same of them, and `tests/docker.rs` that a real server still does.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fits {
    Yes,
    /// The server answers with this error code.
    Refused(i32),
    /// The server takes it, often as another value. The simulator does not know which, and says so.
    Unknown,
}

pub const VALUES: &[(&str, &str, Fits)] = {
    use Fits::{Refused, Unknown, Yes};
    &[
        ("String", "", Yes),
        ("String", "it's", Yes),
        ("UInt8", "0", Yes),
        ("UInt8", "255", Yes),
        ("UInt8", "300", Unknown),
        ("UInt8", "-1", Refused(457)),
        ("UInt8", "+1", Refused(457)),
        ("UInt8", "007", Refused(457)),
        ("UInt8", "1 OR 1", Refused(457)),
        ("UInt8", "", Refused(32)),
        ("UInt64", "18446744073709551615", Yes),
        ("UInt64", "18446744073709551616", Unknown),
        ("Int8", "-128", Yes),
        ("Int8", "200", Unknown),
        ("Int64", "-5", Yes),
        ("Int64", "-05", Refused(457)),
        ("Int64", "", Refused(32)),
        ("Float64", "1.5", Yes),
        ("Float64", "nan", Unknown),
        ("Float64", "1.5x", Refused(457)),
        ("Float64", "x", Refused(72)),
        ("Bool", "true", Yes),
        ("Bool", "0", Yes),
        ("Bool", "ON", Yes),
        ("Bool", "disabled", Yes),
        ("Bool", "2", Refused(467)),
        ("Bool", "", Refused(467)),
        ("UUID", "11111111-1111-4111-8111-111111111111", Yes),
        ("UUID", "11111111111141118111111111111111", Unknown),
        ("UUID", "nope", Refused(376)),
        ("UUID", "", Refused(376)),
        ("Date", "2026-01-02", Yes),
        ("Date", "2026-13-40", Unknown),
        ("Date", "20260102", Unknown),
        ("Date", "soon", Refused(38)),
        ("DateTime", "2026-01-02 03:04:05", Yes),
        ("DateTime", "2026-01-02T03:04:05", Unknown),
        ("DateTime", "2026-01-02", Unknown),
        ("DateTime", "soon", Refused(41)),
        ("DateTime", "", Refused(41)),
        ("DateTime64(3)", "2026-01-02 03:04:05.678", Yes),
        ("DateTime64(3)", "soon", Refused(41)),
        ("Array(String)", "[]", Yes),
        ("Array(String)", r"['a', 'it\'s']", Yes),
        ("Array(String)", "a", Refused(130)),
        ("Array(String)", "", Refused(130)),
        ("Array(String)", "[a]", Unknown),
        ("Array(String)", "['a'", Unknown),
        ("Array(UInt8)", "[1, 2]", Yes),
        ("Array(UInt8)", "[1, -2]", Unknown),
        ("Map(String, String)", "{'a': 'b'}", Unknown),
    ]
};
