/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * typedAddress.ts: The scheme a typed address is read with: any scheme the address names, which the server refuses unless it is the web's, and https otherwise.
 * The channel suggestions and the profile test read it.
 */

import { namedScheme } from "../../utils/rules/webUrl.shared.ts";

/**
 * Gives a typed address the https scheme unless it names a scheme of its own, so an address typed as its bare host, or a profile's domain, names the site it
 * would open. An address naming any scheme, in any case, keeps it as typed, so the server refuses one other than the web's with its own sentence rather than
 * reading it as an https address, and a host followed by a port, which names no scheme, gains https as a bare host does. An empty address stays empty, so a
 * field left blank reads as nothing rather than as a scheme alone.
 * @param address - The address as typed.
 * @returns The address as typed when it names a scheme or is empty, and the address opening with https otherwise.
 */
export function withScheme(address: string): string {

  return (address && (namedScheme(address) === null)) ? "https://" + address : address;
}
