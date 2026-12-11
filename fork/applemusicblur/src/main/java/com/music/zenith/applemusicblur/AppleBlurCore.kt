package com.music.zenith.applemusicblur

/**
 * Fork stub for the closed-source `:applemusicblur` module, which lives in
 * a private repo this fork cannot fetch.
 *
 * The real module's renderer wraps these values with Apple Music blur
 * behaviour; the stub passes them through unchanged, so the app keeps
 * building and the player keeps its ordinary blurred backdrop — the same
 * degradation the motion engine already documents for forks (it looks the
 * implementation up by name and carries on without it). Only `bind` is
 * referenced anywhere in the app: the motion implementation is found by
 * reflection and tolerates its absence, so it needs no stub.
 */
object AppleBlurCore {
    fun <T> bind(value: T): T = value
}
