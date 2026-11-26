/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * question.shared.ts: The ids of the page's one question dialog, which the server renders once and the page writes each question into.
 */

/**
 * The ids of the question dialog and of the parts each question writes: its title, the sentence the dialog is described by, its way out and its act's button.
 */
export const QUESTION_IDS = {

  act: "page-question-act",
  dialog: "page-question",
  sentence: "page-question-sentence",
  title: "page-question-title",
  wayOut: "page-question-way-out"
} as const;
