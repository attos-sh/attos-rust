pub const QUANTA_SCALE: i128 = 1_000_000_000;

/// Parse an exact gateway decimal string into scaled `10^9` `i128` quanta (never floats).
pub fn parse_quanta(raw: &str) -> Option<i128> {
    if raw.is_empty() {
        return None;
    }
    let (neg, rest) = if let Some(stripped) = raw.strip_prefix('-') {
        (true, stripped)
    } else {
        (false, raw)
    };
    if rest.is_empty() {
        return None;
    }

    let (whole_str, frac_str) = match rest.split_once('.') {
        Some((w, f)) => {
            if w.is_empty() || f.is_empty() || f.len() > 9 {
                return None;
            }
            (w, f)
        }
        None => (rest, ""),
    };

    if !whole_str.bytes().all(|b| b.is_ascii_digit())
        || !frac_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let mut whole: i128 = 0;
    for b in whole_str.bytes() {
        whole = whole.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }

    let mut frac: i128 = 0;
    for b in frac_str.bytes() {
        frac = frac.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }
    for _ in frac_str.len()..9 {
        frac = frac.checked_mul(10)?;
    }

    let scaled = whole.checked_mul(QUANTA_SCALE)?.checked_add(frac)?;
    if scaled == 0 {
        return Some(0);
    }
    if neg {
        scaled.checked_neg()
    } else {
        Some(scaled)
    }
}
