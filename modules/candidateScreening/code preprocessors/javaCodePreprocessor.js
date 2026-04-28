/**
 * Java Code Preprocessor Utility
 *
 * Preprocesses Java code to handle class name issues with Judge0.
 * Judge0 compiles Java code as Main.java and runs 'java Main', so:
 * 1. The class containing the main method must be named 'Main'
 * 2. Other classes should not be public to avoid filename conflicts
 */

/**
 * Preprocesses Java code to handle class name issues with Judge0
 * Judge0 compiles Java code as Main.java and runs 'java Main'
 *
 * Strategy:
 * 1. Find the class containing the main method
 * 2. Rename that class to 'Main' and update all references
 * 3. Remove 'public' modifier from other classes (if present) to avoid filename conflicts
 *
 * @param {string} code - The Java source code to preprocess
 * @returns {string} - The preprocessed Java code
 */
function preprocessJavaCode(code) {
  try {
    // Pattern to match class declarations: (public)? class ClassName
    const classPattern = /(public\s+)?class\s+(\w+)/g;

    // Find all class declarations
    const classDeclarations = [];
    let match;

    // Reset regex lastIndex to ensure we search from the beginning
    classPattern.lastIndex = 0;
    while ((match = classPattern.exec(code)) !== null) {
      classDeclarations.push({
        fullMatch: match[0],
        hasPublic: match[1] !== undefined && match[1].trim() !== "",
        className: match[2],
        index: match.index,
      });
    }

    if (classDeclarations.length === 0) {
      return code; // No classes found
    }

    // Find which class contains the main method
    let mainClass = null;
    for (const classDecl of classDeclarations) {
      // Check if this class contains "public static void main"
      const classStart = classDecl.index;
      const classEnd = findClassEnd(code, classStart);

      if (classEnd === -1) {
        // Couldn't find class end, skip this class
        continue;
      }

      const classBody = code.substring(classStart, classEnd);

      // Check if main method exists in this class body
      // Pattern: public static void main(String[] args) or public static void main(String args[])
      const mainMethodPattern =
        /public\s+static\s+void\s+main\s*\(\s*String\s*(\[\s*\]|args\s*\[\s*\])\s*args?\s*\)/;
      if (mainMethodPattern.test(classBody)) {
        mainClass = classDecl;
        break;
      }
    }

    // If no main method found, check if any class is already named Main
    if (!mainClass) {
      mainClass = classDeclarations.find((c) => c.className === "Main");
    }

    // If still no main class found, assume the first public class or first class
    if (!mainClass && classDeclarations.length > 0) {
      mainClass =
        classDeclarations.find((c) => c.hasPublic) || classDeclarations[0];
    }

    if (!mainClass) {
      return code; // No entry point found
    }

    // If main class is already named Main, we still need to handle other classes
    const needsRename = mainClass.className !== "Main";

    // Step 1: Rename the main class to Main and update references
    if (needsRename) {
      const mainClassName = mainClass.className;

      // Replace class declaration - be careful with word boundaries
      const mainClassDeclarationRegex = new RegExp(
        `(public\\s+)?class\\s+${escapeRegex(mainClassName)}\\b`,
        "g"
      );
      const newMainDeclaration = mainClass.hasPublic
        ? "public class Main"
        : "class Main";
      code = code.replace(mainClassDeclarationRegex, newMainDeclaration);

      // Replace all other references to the main class name
      // Use word boundaries to avoid partial matches (e.g., 'Sum' in 'sumValue')
      // But be careful not to replace it in strings or comments
      code = replaceClassNameSafely(code, mainClassName, "Main");
    }

    // Step 2: Remove 'public' modifier from other classes
    // This prevents "class X is public, should be declared in a file named X.java" errors
    for (const classDecl of classDeclarations) {
      if (classDecl.className !== "Main" && classDecl.hasPublic) {
        // Remove 'public' from this class declaration
        const otherClassRegex = new RegExp(
          `public\\s+class\\s+${escapeRegex(classDecl.className)}\\b`,
          "g"
        );
        code = code.replace(otherClassRegex, `class ${classDecl.className}`);
      }
    }

    return code;
  } catch (error) {
    console.error("Error preprocessing Java code:", error);
    // Return original code if preprocessing fails
    return code;
  }
}

/**
 * Helper method to safely replace class name references
 * Avoids replacing class names inside strings or comments
 *
 * @param {string} code - The Java source code
 * @param {string} oldName - The old class name to replace
 * @param {string} newName - The new class name
 * @returns {string} - The code with class name replaced
 */
function replaceClassNameSafely(code, oldName, newName) {
  const escapedOldName = escapeRegex(oldName);
  const classNameRegex = new RegExp(`\\b${escapedOldName}\\b`, "g");

  let result = "";
  let i = 0;
  let inString = false;
  let stringChar = null;
  let inSingleLineComment = false;
  let inMultiLineComment = false;

  while (i < code.length) {
    const char = code[i];
    const nextChar = i + 1 < code.length ? code[i + 1] : "";
    const prevChar = i > 0 ? code[i - 1] : "";

    // Handle strings
    if (!inString && !inSingleLineComment && !inMultiLineComment) {
      if (char === '"' || char === "'") {
        inString = true;
        stringChar = char;
        result += char;
        i++;
        continue;
      }
    } else if (inString) {
      if (char === stringChar && prevChar !== "\\") {
        inString = false;
        stringChar = null;
      }
      result += char;
      i++;
      continue;
    }

    // Handle single-line comments
    if (!inString && !inMultiLineComment) {
      if (char === "/" && nextChar === "/") {
        inSingleLineComment = true;
        result += char;
        i++;
        continue;
      } else if (inSingleLineComment && char === "\n") {
        inSingleLineComment = false;
      }
    }

    // Handle multi-line comments
    if (!inString && !inSingleLineComment) {
      if (char === "/" && nextChar === "*") {
        inMultiLineComment = true;
        result += char;
        i++;
        continue;
      } else if (inMultiLineComment && char === "*" && nextChar === "/") {
        inMultiLineComment = false;
        result += char;
        i++;
        continue;
      }
    }

    // If we're in a comment or string, just copy the character
    if (inString || inSingleLineComment || inMultiLineComment) {
      result += char;
      i++;
      continue;
    }

    // Check if we found the class name
    const remaining = code.substring(i);
    const match = remaining.match(new RegExp(`^\\b${escapedOldName}\\b`));

    if (match) {
      result += newName;
      i += oldName.length;
    } else {
      result += char;
      i++;
    }
  }

  return result;
}

/**
 * Helper method to find the end of a class definition
 * Returns the index of the character after the closing brace, or -1 if not found
 *
 * @param {string} code - The Java source code
 * @param {number} startIndex - The starting index of the class declaration
 * @returns {number} - The index after the closing brace, or -1 if not found
 */
function findClassEnd(code, startIndex) {
  let braceCount = 0;
  let inString = false;
  let stringChar = null;
  let inSingleLineComment = false;
  let inMultiLineComment = false;
  let i = startIndex;

  // Find the opening brace of the class
  while (i < code.length) {
    const char = code[i];
    const nextChar = i + 1 < code.length ? code[i + 1] : "";
    const prevChar = i > 0 ? code[i - 1] : "";

    // Skip until we find the class opening brace
    if (char === "{") {
      braceCount = 1;
      i++;
      break;
    }
    i++;
  }

  if (i >= code.length || braceCount === 0) {
    return -1; // Couldn't find opening brace
  }

  // Track braces, handling strings and comments
  while (i < code.length && braceCount > 0) {
    const char = code[i];
    const nextChar = i + 1 < code.length ? code[i + 1] : "";
    const prevChar = i > 0 ? code[i - 1] : "";

    // Handle strings
    if (!inString && !inSingleLineComment && !inMultiLineComment) {
      if (char === '"' || char === "'") {
        inString = true;
        stringChar = char;
      }
    } else if (inString) {
      if (char === stringChar && prevChar !== "\\") {
        inString = false;
        stringChar = null;
      }
    }

    // Handle single-line comments
    if (!inString && !inMultiLineComment) {
      if (char === "/" && nextChar === "/") {
        inSingleLineComment = true;
      } else if (inSingleLineComment && char === "\n") {
        inSingleLineComment = false;
      }
    }

    // Handle multi-line comments
    if (!inString && !inSingleLineComment) {
      if (char === "/" && nextChar === "*") {
        inMultiLineComment = true;
        i += 2;
        continue;
      } else if (inMultiLineComment && char === "*" && nextChar === "/") {
        inMultiLineComment = false;
        i += 2;
        continue;
      }
    }

    // Count braces (only when not in string or comment)
    if (!inString && !inSingleLineComment && !inMultiLineComment) {
      if (char === "{") {
        braceCount++;
      } else if (char === "}") {
        braceCount--;
      }
    }

    i++;
  }

  return braceCount === 0 ? i : -1;
}

/**
 * Escape special regex characters in a string
 *
 * @param {string} str - The string to escape
 * @returns {string} - The escaped string
 */
function escapeRegex(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

module.exports = {
  preprocessJavaCode,
  replaceClassNameSafely,
  findClassEnd,
  escapeRegex,
};
