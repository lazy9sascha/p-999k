#[cfg(target_os = "macos")]
// Use the safe Security.framework wrapper for Keychain access and randomness.
use security_framework::os::macos::keychain::{KeychainUserInteractionLock, SecKeychain};
use security_framework::os::macos::passwords::find_generic_password;
use security_framework::random::SecRandom;
const ITEM_NOT_FOUND: i32 = -25300;
const DUPLICATE_ITEM: i32 = -25299;
use super::Item;
use std::io;

fn keychain_error(error: security_framework::base::Error) -> io::Error {
    io::Error::other(format!("macOS Keychain error ({})", error.code()))
}

fn add_missing(item: &Item, bearer: &[u8]) -> security_framework::base::Result<()> {
    SecKeychain::default()?.add_generic_password(item.service, &item.account, bearer)
}

pub(super) fn get(item: &Item) -> io::Result<Option<Vec<u8>>> {
    let Some(value) = get_raw(item, 256)? else {
        return Ok(None);
    };
    if !value.iter().all(|byte| (33..=126).contains(byte)) {
        return Err(io::Error::other("invalid bearer in macOS Keychain"));
    }
    Ok(Some(value))
}

pub(super) fn get_raw(item: &Item, max: usize) -> io::Result<Option<Vec<u8>>> {
    match find_generic_password(None, item.service, &item.account) {
        Ok((password, _)) => {
            let bytes = password.as_ref();
            if bytes.is_empty() || bytes.len() > max {
                return Err(io::Error::other("invalid macOS Keychain item size"));
            }
            Ok(Some(bytes.to_vec()))
        }
        Err(error) if error.code() == ITEM_NOT_FOUND => Ok(None),
        Err(error) => Err(keychain_error(error)),
    }
}

pub(super) fn get_or_create(item: &Item) -> io::Result<Vec<u8>> {
    if let Some(secret) = get(item)? {
        return Ok(secret);
    }
    let bearer = random_bearer()?;
    match add_missing(item, &bearer) {
        Ok(()) => Ok(bearer),
        Err(error) if error.code() == DUPLICATE_ITEM => {
            get(item)?.ok_or_else(|| keychain_error(error))
        }
        Err(error) => Err(keychain_error(error)),
    }
}

pub(super) fn random_bearer() -> io::Result<Vec<u8>> {
    use base64::Engine;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(random_bytes()?)
        .into_bytes())
}

pub(super) fn random_repair_bearer() -> io::Result<Vec<u8>> {
    Ok(random_bytes()?
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
        .into_bytes())
}

fn random_bytes() -> io::Result<[u8; 32]> {
    let mut random = [0; 32];
    // The safe wrapper reports an I/O error, not the original Security OSStatus.
    SecRandom::default()
        .copy_bytes(&mut random)
        .map_err(|error| io::Error::other(format!("macOS random generation failed: {error}")))?;
    Ok(random)
}

pub(super) fn put_missing(item: &Item, bearer: &[u8]) -> io::Result<()> {
    super::valid_bearer(bearer)?;
    put_raw_missing(item, bearer, 256)
}

pub(super) fn put_raw_missing(item: &Item, bearer: &[u8], max: usize) -> io::Result<()> {
    if bearer.is_empty() || bearer.len() > max {
        return Err(io::Error::other("invalid macOS Keychain item size"));
    }
    match add_missing(item, bearer) {
        Ok(()) => Ok(()),
        Err(error) if error.code() == DUPLICATE_ITEM => {
            if get_raw(item, max)?.as_deref() == Some(bearer) {
                Ok(())
            } else {
                Err(io::Error::other(
                    "stored item differs; no credential replaced",
                ))
            }
        }
        Err(error) => Err(keychain_error(error)),
    }
}

/// Look for an item without reading its value, so macOS does not ask for access.
pub(super) fn exists(item: &Item) -> io::Result<bool> {
    use security_framework::item::{ItemClass, ItemSearchOptions};
    match ItemSearchOptions::new()
        .class(ItemClass::generic_password())
        .service(item.service)
        .account(&item.account)
        .load_attributes(true)
        .search()
    {
        Ok(found) => Ok(!found.is_empty()),
        Err(error) if error.code() == ITEM_NOT_FOUND => Ok(false),
        Err(error) => Err(keychain_error(error)),
    }
}

/// Try to read an item and drop its value. A locked Keychain, an item that does not trust this
/// program, and a question that the person declines all give the same answer.
pub(super) fn readable(item: &Item) -> bool {
    find_generic_password(None, item.service, &item.account).is_ok()
}

pub(super) fn without_prompts() -> io::Result<KeychainUserInteractionLock> {
    SecKeychain::disable_user_interaction().map_err(keychain_error)
}

/// Change only the service name of an item. The secret is not read or written, and the
/// programs that may read the item stay the same.
pub(super) fn change_service(from: &Item, to: &Item) -> io::Result<()> {
    use security_framework::item::{ItemClass, ItemSearchOptions, ItemUpdateOptions, update_item};
    let mut search = ItemSearchOptions::new();
    search
        .class(ItemClass::generic_password())
        .service(from.service)
        .account(&from.account);
    let mut update = ItemUpdateOptions::new();
    update.set_service(to.service);
    update_item(&search, &update).map_err(keychain_error)
}
