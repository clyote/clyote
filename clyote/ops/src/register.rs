//! The destinations the operator commands register before they load configuration: the one
//! registration of the build (`clyote-destinations`), which `clyote`, `clyote-transform` and `clyote-enrich` call
//! too. So `history` opens the same control store that `clyote run` writes, and a destination type
//! compiled out is reported with its missing feature.

/// Register the destinations and secret syntaxes the commands load with. Idempotent; configuration
/// loading relies on it. The source features of the registration stay off here, so no source
/// manifest is loaded by the operator binaries.
pub(crate) fn register_destinations() {
    clyote_destinations::register().expect("destination registration rejected");
}
