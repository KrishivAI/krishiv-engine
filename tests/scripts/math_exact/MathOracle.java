// SPDX-License-Identifier: Apache-2.0
// Spark's answers for the math functions, computed with the calls Spark 4.2.0's expressions make
// (sql/catalyst/.../expressions/mathExpressions.scala): java.lang.Math for most, java.lang.StrictMath
// for exp, expm1, the logs and pow; the asinh, acosh and atanh bodies follow that file
// (Apache-2.0). `strict_<fn>` is StrictMath's answer for a function Spark runs through Math: where
// it equals `<fn>`, no CPU-specific intrinsic is involved.
// Arguments: inputs.bin (u64 bit patterns, little endian), pairs.bin (x, y interleaved), out dir.
import java.io.*;
import java.nio.*;
import java.nio.file.*;
import java.util.function.DoubleBinaryOperator;
import java.util.function.DoubleUnaryOperator;

public class MathOracle {
    static double asinh(double x) {
        double ax = Math.abs(x);
        double w;
        if (Double.isInfinite(ax) || Double.isNaN(ax) || ax < 1.0 / (1 << 28)) {
            w = ax;
        } else if (ax > (1 << 28)) {
            w = StrictMath.log(ax) + StrictMath.log(2.0);
        } else if (ax > 2.0) {
            w = StrictMath.log(2.0 * ax + 1.0 / (Math.sqrt(x * x + 1.0) + ax));
        } else {
            double t = x * x;
            w = StrictMath.log1p(ax + t / (1.0 + Math.sqrt(1.0 + t)));
        }
        return Math.copySign(w, x);
    }

    static double acosh(double x) {
        if (x < 1.0) {
            return Double.NaN;
        } else if (x >= (1 << 28)) {
            return StrictMath.log(x) + StrictMath.log(2.0);
        } else if (x == 1.0) {
            return 0.0;
        } else if (x > 2.0) {
            return StrictMath.log(2.0 * x - 1.0 / (x + Math.sqrt(x * x - 1.0)));
        }
        double t = x - 1.0;
        return StrictMath.log1p(t + Math.sqrt(2.0 * t + t * t));
    }

    static LongBuffer read(String path) throws IOException {
        return ByteBuffer.wrap(Files.readAllBytes(Paths.get(path))).order(ByteOrder.LITTLE_ENDIAN).asLongBuffer();
    }

    static void write(Path dir, String name, ByteBuffer out) throws IOException {
        Files.write(dir.resolve(name + ".bin"), out.array());
        System.out.println(name);
    }

    public static void main(String[] args) throws Exception {
        LongBuffer in = read(args[0]);
        LongBuffer pairs = read(args[1]);
        Path dir = Paths.get(args[2]);
        Files.createDirectories(dir);
        String[] names = {"sin", "cos", "tan", "asin", "acos", "atan", "sinh", "cosh", "tanh", "exp", "expm1",
            "log", "log2", "log10", "log1p", "cbrt", "sqrt", "rint", "asinh", "acosh", "atanh", "cot", "csc",
            "sec", "degrees", "radians", "signum", "strict_sin", "strict_cos", "strict_tan", "strict_asin",
            "strict_acos", "strict_atan", "strict_sinh", "strict_cosh", "strict_tanh", "strict_cbrt"};
        DoubleUnaryOperator[] fs = {Math::sin, Math::cos, Math::tan, Math::asin, Math::acos, Math::atan, Math::sinh,
            Math::cosh, Math::tanh, StrictMath::exp, StrictMath::expm1, StrictMath::log,
            x -> StrictMath.log(x) / StrictMath.log(2), StrictMath::log10, StrictMath::log1p, Math::cbrt, Math::sqrt,
            Math::rint, MathOracle::asinh, MathOracle::acosh,
            x -> 0.5 * (StrictMath.log1p(x) - StrictMath.log1p(-x)), x -> 1 / Math.tan(x), x -> 1 / Math.sin(x),
            x -> 1 / Math.cos(x), Math::toDegrees, Math::toRadians, Math::signum, StrictMath::sin, StrictMath::cos,
            StrictMath::tan, StrictMath::asin, StrictMath::acos, StrictMath::atan, StrictMath::sinh,
            StrictMath::cosh, StrictMath::tanh, StrictMath::cbrt};
        int n = in.remaining();
        for (int f = 0; f < names.length; f++) {
            ByteBuffer out = ByteBuffer.allocate(8 * n).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < n; i++) {
                out.putLong(Double.doubleToRawLongBits(fs[f].applyAsDouble(Double.longBitsToDouble(in.get(i)))));
            }
            write(dir, names[f], out);
        }
        String[] binary = {"pow", "atan2", "hypot", "logarithm", "strict_atan2", "strict_hypot"};
        DoubleBinaryOperator[] bs = {StrictMath::pow, (y, x) -> Math.atan2(y + 0.0, x + 0.0), Math::hypot,
            (b, x) -> StrictMath.log(x) / StrictMath.log(b), (y, x) -> StrictMath.atan2(y + 0.0, x + 0.0),
            StrictMath::hypot};
        int m = pairs.remaining() / 2;
        for (int f = 0; f < binary.length; f++) {
            ByteBuffer out = ByteBuffer.allocate(8 * m).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < m; i++) {
                out.putLong(Double.doubleToRawLongBits(bs[f].applyAsDouble(
                    Double.longBitsToDouble(pairs.get(2 * i)), Double.longBitsToDouble(pairs.get(2 * i + 1)))));
            }
            write(dir, binary[f], out);
        }
        System.out.println("java " + System.getProperty("java.runtime.version") + " " + System.getProperty("os.arch"));
    }
}
