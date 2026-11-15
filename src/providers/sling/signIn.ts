/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Sling TV's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Sling TV, which its tuning module names and the providers' registry lists.
export const slingSignIn: SignIn = {

  id: "sling",
  name: "Sling TV",
  startPage: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z",
  stateKey: "sling.com"
};
