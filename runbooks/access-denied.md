# Logins or permissions are rejected

## Log signs
- authentication failure, Failed password for, invalid user, login failed
- permission denied, access denied, 401 Unauthorized, 403 Forbidden
- token expired, invalid signature, certificate has expired, handshake failed

## What it means
A caller was identified as not allowed. A few such lines are normal. A sudden rise from one
program points to a changed secret or right; many different users from few addresses point
to someone guessing passwords.

## Likely causes
- A password, key or token that expired or was changed in one place only.
- File or database rights that changed with a release or a new user.
- An expired certificate, or a clock that is wrong.
- A password-guessing attack on an open port.

## Next steps
1. Decide which case it is: one program failing always, or many names failing in turn.
2. For a program, check the age of its secret and who last changed the rights it needs.
3. For guessing, block the addresses, and check whether any login succeeded after failures.
4. Check the expiry date of certificates and the clock of both machines.
