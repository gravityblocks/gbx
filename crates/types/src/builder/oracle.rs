//! The account checks a builder makes on an oracle update
//! (`RelayToBuilder::OracleUpdate`), which needs the account owners the TPU
//! receiver does not have.

use solana_address::Address;
use solana_svm_transaction::svm_message::SVMMessage;

const COMPUTE_BUDGET: Address =
    Address::from_str_const("ComputeBudget111111111111111111111111111111");
const SYSVAR: Address = Address::from_str_const("Sysvar1111111111111111111111111111111111111");
/// Built by the runtime per transaction: no stored account.
const INSTRUCTIONS_SYSVAR: Address =
    Address::from_str_const("Sysvar1nstructions1111111111111111111111111");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleAccountsError {
    /// It calls no program but Compute Budget.
    NoProgramCall,
    AccountMissing,
    /// It writes an account its program does not own.
    NotOwned,
    /// It reads an account neither its program owns nor a sysvar.
    ReadsOtherAccount,
    /// It writes no account but its fee payer.
    NoWrites,
}

/// Checks an oracle update's accounts against their owners.
///
/// It must write, its fee payer aside, only accounts its program owns, at
/// least one, and read only those and sysvars. Its program is the one it calls
/// besides Compute Budget. `owner` gives an account's owner, or `None` if it
/// does not exist, which includes an account with 0 lamports.
pub fn verify_oracle_update(
    tx: &impl SVMMessage,
    mut owner: impl FnMut(&Address) -> Option<Address>,
) -> Result<(), OracleAccountsError> {
    let program = *tx
        .program_instructions_iter()
        .map(|(program, _)| program)
        .find(|&&program| program != COMPUTE_BUDGET)
        .ok_or(OracleAccountsError::NoProgramCall)?;
    let mut writes = false;
    for (index, account) in tx.account_keys().iter().enumerate().skip(1) {
        let writable = tx.is_writable(index);
        if !writable && (tx.is_invoked(index) || *account == INSTRUCTIONS_SYSVAR) {
            continue;
        }
        match owner(account).ok_or(OracleAccountsError::AccountMissing)? {
            owner if owner == program => writes |= writable,
            owner if !writable && owner == SYSVAR => {}
            _ if writable => return Err(OracleAccountsError::NotOwned),
            _ => return Err(OracleAccountsError::ReadsOtherAccount),
        }
    }
    if !writes {
        return Err(OracleAccountsError::NoWrites);
    }
    Ok(())
}
