// Serve Monaco from LakeSpace's own bundle. The editor package otherwise loads its
// code from a public CDN, which leaves the editor blank on a deployment
// without internet access and adds an outside origin to every SQL session.
import { loader } from "@monaco-editor/react";
import * as monaco from "monaco-editor/editor";
// The editing features the SQL, Python and Markdown editors use, instead of
// every feature: no language here has code lenses, inlay hints, colours,
// symbols, rename, inline completions or a diff view, so those stay out of the bundle.
import "monaco-editor/features/codeEditor/register";
import "monaco-editor/features/codicon/register";
import "monaco-editor/features/anchorSelect/register";
import "monaco-editor/features/bracketMatching/register";
import "monaco-editor/features/caretOperations/register";
import "monaco-editor/features/clipboard/register";
import "monaco-editor/features/comment/register";
import "monaco-editor/features/contextmenu/register";
import "monaco-editor/features/cursorUndo/register";
import "monaco-editor/features/dnd/register";
import "monaco-editor/features/find/register";
import "monaco-editor/features/folding/register";
import "monaco-editor/features/fontZoom/register";
import "monaco-editor/features/format/register";
import "monaco-editor/features/hover/register";
import "monaco-editor/features/indentation/register";
import "monaco-editor/features/insertFinalNewLine/register";
import "monaco-editor/features/lineSelection/register";
import "monaco-editor/features/linesOperations/register";
import "monaco-editor/features/longLinesHelper/register";
import "monaco-editor/features/multicursor/register";
import "monaco-editor/features/placeholderText/register";
import "monaco-editor/features/smartSelect/register";
import "monaco-editor/features/snippet/register";
import "monaco-editor/features/suggest/register";
import "monaco-editor/features/tokenization/register";
import "monaco-editor/features/toggleTabFocusMode/register";
import "monaco-editor/features/unusualLineTerminators/register";
import "monaco-editor/features/wordHighlighter/register";
import "monaco-editor/features/wordOperations/register";
import "monaco-editor/features/wordPartOperations/register";
import "monaco-editor/features/readOnlyMessage/register";
import "monaco-editor/features/iPadShowKeyboard/register";
import "monaco-editor/features/quickHelp/register";
import "monaco-editor/features/gotoLine/register";
import "monaco-editor/features/quickCommand/register";
// The editor core the feature entry points leave to the full bundle: cursor and
// editing commands, the caret commands, the suggestion widget and its strings.
import "monaco-editor/editor/browser/coreCommands.js";
import "monaco-editor/editor/contrib/caretOperations/browser/caretOperations.js";
import "monaco-editor/editor/contrib/suggest/browser/suggestController.js";
import "monaco-editor/editor/common/standaloneStrings.js";
import "./monaco-codicon-modifiers.css";
import "monaco-editor/languages/definitions/markdown/register";
import "monaco-editor/languages/definitions/python/register";
import "monaco-editor/languages/definitions/sql/register";
import EditorWorker from "monaco-editor/editor/editor.worker.js?worker";

// The basic SQL, Python and Markdown languages run on the generic editor worker.
self.MonacoEnvironment = { getWorker: () => new EditorWorker() };

loader.config({ monaco });
