use super::*;

#[test]
fn headers_are_the_pairs_of_the_otel_variable() {
    let headers = header_map("Authorization=Bearer%20abc, x-team = data ,broken,=x,y=");
    assert_eq!(headers.len(), 2);
    assert_eq!(headers["Authorization"], "Bearer%20abc");
    assert_eq!(headers["x-team"], "data");
}
