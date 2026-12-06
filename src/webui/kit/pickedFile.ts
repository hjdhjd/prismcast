/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pickedFile.ts: The page's one read of the file a picker chose, which hands the file's text to an import.
 */

import { failureOutcomes } from "./answers.ts";

/**
 * The import a picked file's text is handed to, with the words it says a failure in.
 */
export interface PickedFileImport {

  // The import's words, as "Failed to import settings", which a read that fails opens its sentence with.
  readonly failure: string;

  // The import, which takes the file's text.
  readonly importText: (text: string) => Promise<void> | void;
}

/**
 * Reads the file a picker chose as text and hands the text to an import, then clears the picker however the read and the import end, so choosing the same file
 * again starts another import. A picker that chose no file starts nothing. A read that fails starts no import and says why with the import's words through
 * failureOutcomes, the one path a failure's sentence and its console line take. The file is read through its own text(), which the File API defines as a UTF-8
 * read, the encoding PrismCast writes its exports in. UTF-8 is the one encoding an import supports: a file saved in another reads as whatever the browser makes
 * of its bytes, and the import answers that text as it answers any other. Only the read is tried, so a throw in the import reaches the caller as itself rather
 * than as the import's failure sentence.
 * @param picker - The file picker.
 * @param fileImport - The import and its words.
 */
export async function readPickedFile(picker: HTMLInputElement, { failure, importText }: PickedFileImport): Promise<void> {

  const file = picker.files?.[0];

  if(!file) {

    return;
  }

  try {

    let text: string;

    try {

      text = await file.text();
    } catch(error) {

      failureOutcomes(failure).fail(error);

      return;
    }

    await importText(text);
  } finally {

    picker.value = "";
  }
}
