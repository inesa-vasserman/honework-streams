
import { createReadStream, createWriteStream } from "node:fs";
import { mkdir } from "node:fs/promises";
import { resolve, dirname } from "node:path";
import { Transform } from "node:stream";
import { pipeline } from "node:stream/promises";

const [inputPath, outputPath, searchText, replaceText] =
    process.argv.slice(2);

if (!inputPath || !outputPath || !searchText || replaceText === undefined) {
    console.error("Missing required arguments");
    process.exit(1);
}

if (resolve(inputPath) === resolve(outputPath)) {
    console.error("Input and output files must be different");
    process.exit(1);
}

class TextReplaceTransform extends Transform {
    constructor() {
        super({ decodeStrings: false });
        this.pendingText = "";
    }

    _transform(chunk, encoding, callback) {
        const combined = this.pendingText + chunk;

        let safeEnd = Math.max(
            0,
            combined.length - searchText.length + 1
        );

        let searchFrom = 0;

        while (true) {
            const matchIndex = combined.indexOf(searchText, searchFrom);

            if (matchIndex === -1 || matchIndex >= safeEnd) {
                break;
            }

            if (matchIndex + searchText.length > safeEnd) {
                safeEnd = matchIndex;
                break;
            }

            searchFrom = matchIndex + searchText.length;
        }

        const ready = combined.slice(0, safeEnd);

        this.pendingText = combined.slice(safeEnd);

        callback(null, ready.replaceAll(searchText, replaceText));
    }

    _flush(callback) {
        const result = this.pendingText.replaceAll(searchText, replaceText);
        callback(null, result);
    }
}

try {
    await mkdir(dirname(outputPath), { recursive: true });

    const source = createReadStream(inputPath, {
        encoding: "utf8",
        highWaterMark: 8
    });

    const transformer = new TextReplaceTransform();
    const destination = createWriteStream(outputPath);

    await pipeline(source, transformer, destination);

    console.log("File processed successfully");

} catch (error) {
    console.error("Processing failed:", error.message);
    process.exitCode = 1;
}
