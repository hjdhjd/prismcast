/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * poll.ts: The poller the page's waits on the server share: the login status poll and the restart wait's health poll.
 */

/**
 * Polls on a fixed interval, one poll at a time: a tick that comes while the last poll still waits on its answer passes, so the next poll starts only after the
 * one before it has settled and a slow answer delays it rather than overlapping it. A poll ends the polling through the step this returns, as its owner does,
 * and a poll that rejects reaches the console as itself while the polling goes on.
 * @param poll - One poll.
 * @param everyMs - How often the poller ticks, in milliseconds.
 * @returns The step that stops the polling.
 */
export function startPolling(poll: () => Promise<void>, everyMs: number): () => void {

  let polling = false;

  const ticks = window.setInterval(() => {

    if(polling) {

      return;
    }

    polling = true;

    void poll().finally(() => {

      polling = false;
    });
  }, everyMs);

  return () => {

    window.clearInterval(ticks);
  };
}
