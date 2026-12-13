// The TypeScript runtime against the Go runtime: vectors.json is written
// by go/lib/mf2 (MF2_UPDATE_VECTORS=1 go test ./lib/mf2/) — every
// formatting case of the Unicode conformance suite plus w17's own, with
// the string and the error types the Go runtime produced. This runtime
// must produce the same bytes and the same errors.
import { describe, expect, it } from "vitest";
import vectors from "./vectors.json" with { type: "json" };
import {
  type Arg,
  type Call,
  type Direction,
  type Functions,
  type Handler,
  type MF2Error,
  type Message,
  type Value,
  NumberValue,
  StringValue,
  bad,
  builtins,
  digitOption,
  format,
  intFrac,
  isZero,
  optionString,
  parseDecimal,
  parseDecimalLoose,
  decimalFromNumber,
  roundAt,
  stripTrailingZeros,
  withFraction,
  type Decimal,
  Money,
} from "../src/index.js";

interface Vector {
  src: string;
  message: Message;
  locale: string;
  args?: {
    name: string;
    value: string | number | { money: { units: string; scale: number; currency: string } };
  }[];
  bidi: "default" | "none";
  exp: string;
  errors: string[];
}

// The specification's test functions (test/README.md), as in the Go test.
class TestValue implements Value {
  input: Decimal = { neg: false, digits: "0", exp: 0 };
  decimalPlaces = 0;
  failsFormat = false;
  failsSelect = false;
  readonly canFormat: boolean;
  readonly canSelect: boolean;
  constructor(canFormat: boolean, canSelect: boolean) {
    this.canFormat = canFormat;
    this.canSelect = canSelect;
  }
  formatString(): string | MF2Error {
    if (!this.canFormat || this.failsFormat)
      return bad("bad-option", "test:function fails to format");
    const r = { ...this.input, neg: false };
    const neg = this.input.neg && !isZero(this.input);
    let s = intFrac(roundAt(r, 0, 1, "trunc"), 0)[0];
    if (this.decimalPlaces === 1) {
      const one = withFraction(roundAt(r, -1, 1, "trunc"), 1);
      s += "." + intFrac(one, 1)[1];
    }
    return neg ? "-" + s : s;
  }
  direction(): Direction {
    return "ltr";
  }
  optionString(): string {
    const [ip, fp] = intFrac(this.input, this.input.exp < 0 ? -this.input.exp : 0);
    return (this.input.neg && !isZero(this.input) ? "-" : "") + ip + (fp ? "." + fp : "");
  }
  selectError(): MF2Error | undefined {
    return !this.canSelect || this.failsSelect ? bad("bad-selector") : undefined;
  }
  match(_l: string, key: string): boolean {
    const one = stripTrailingZeros(this.input);
    if (one.neg || one.digits !== "1" || one.exp !== 0) return false;
    return this.decimalPlaces === 1 ? key === "1.0" || key === "1" : key === "1";
  }
  betterThan(_l: string, k1: string): boolean {
    return k1 === "1.0";
  }
}

function testFunction(canFormat: boolean, canSelect: boolean): Handler {
  return (c: Call): [Value | undefined, MF2Error[]] => {
    const out = new TestValue(canFormat, canSelect);
    const op = c.operand;
    if (op instanceof TestValue) {
      if (!c.fallback) {
        out.input = op.input;
        out.decimalPlaces = op.decimalPlaces;
        out.failsFormat = op.failsFormat;
        out.failsSelect = op.failsSelect;
      }
    } else if (op instanceof NumberValue) {
      out.input = op.value;
    } else if (op instanceof StringValue) {
      const d = parseDecimal(op.s);
      if (!d || c.fallback) return [undefined, [bad("bad-operand", op.s)]];
      out.input = d;
    } else {
      return [undefined, [bad("bad-operand")]];
    }
    if (!op || c.fallback) return [undefined, [bad("bad-operand")]];
    const dp = c.options.get("decimalPlaces");
    if (dp) {
      const n = digitOption(dp);
      if (n === undefined || n > 1) return [undefined, [bad("bad-option", "decimalPlaces")]];
      out.decimalPlaces = n;
    }
    const fails = c.options.get("fails");
    if (fails) {
      switch (optionString(fails)) {
        case "always":
          out.failsFormat = true;
          out.failsSelect = true;
          break;
        case "format":
          out.failsFormat = true;
          break;
        case "select":
          out.failsSelect = true;
          break;
        case "never":
          break;
        default:
          return [out, [bad("bad-option", "fails")]];
      }
    }
    return [out, []];
  };
}

function suiteFunctions(): Functions {
  const fs = builtins();
  fs.set("test:function", testFunction(true, true));
  fs.set("test:select", testFunction(false, true));
  fs.set("test:format", testFunction(true, false));
  return fs;
}

describe("the Go runtime's vectors", () => {
  for (const v of vectors as unknown as Vector[]) {
    it(JSON.stringify(v.src) + " " + v.locale, () => {
      const args: Record<string, Arg> = {};
      for (const a of v.args ?? []) {
        const val = a.value;
        args[a.name] =
          typeof val === "object"
            ? new Money(val.money.units, val.money.scale, val.money.currency)
            : val;
      }
      const r = format(v.message, {
        locale: v.locale,
        args,
        bidi: v.bidi,
        functions: suiteFunctions(),
      });
      expect(r.text).toBe(v.exp);
      expect(r.errors.map((e) => e.type).sort()).toEqual(v.errors);
    });
  }
});

describe("the Go runtime's spelling of numbers", () => {
  it("keeps the sign of -0, as Go's shortest float spelling does", () => {
    expect(decimalFromNumber(-0)).toEqual({ neg: true, digits: "0", exp: 0 });
    expect(decimalFromNumber(0)).toEqual({ neg: false, digits: "0", exp: 0 });
  });
  it("reads an exponent only when it is a whole integer", () => {
    expect(parseDecimalLoose("15e2")).toEqual({ neg: false, digits: "15", exp: 2 });
    expect(parseDecimalLoose("1e5x")).toBeUndefined();
  });
});
