// SPDX-License-Identifier: Apache-2.0
// Spark's answers for the unary math functions on the JVM of the Spark image: the same
// java.lang.Math calls Spark's expressions make (mathExpressions.scala). Reads u64 bit patterns
// (little endian) from args[1], writes one result file per function into args[2].
import java.io.*;
import java.nio.*;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.function.DoubleUnaryOperator;

public class MathOracle {
    public static void main(String[] args) throws Exception {
        byte[] raw = Files.readAllBytes(Paths.get(args[0]));
        LongBuffer in = ByteBuffer.wrap(raw).order(ByteOrder.LITTLE_ENDIAN).asLongBuffer();
        int n = in.remaining();
        Path dir = Paths.get(args[1]);
        Files.createDirectories(dir);
        String[] names = {"sin", "cos", "tan", "asin", "acos", "atan", "sinh", "cosh", "tanh", "exp", "expm1",
            "log", "log10", "log1p", "cbrt", "sqrt", "rint", "log2"};
        DoubleUnaryOperator[] fs = {Math::sin, Math::cos, Math::tan, Math::asin, Math::acos, Math::atan, Math::sinh,
            Math::cosh, Math::tanh, Math::exp, Math::expm1, Math::log, Math::log10, Math::log1p, Math::cbrt,
            Math::sqrt, Math::rint, x -> Math.log(x) / Math.log(2.0)};
        // asinh, acosh, atanh: add once their Spark 4.2 definitions are read from the source tag.
        for (int f = 0; f < names.length; f++) {
            ByteBuffer out = ByteBuffer.allocate(8 * n).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < n; i++) {
                out.putLong(Double.doubleToRawLongBits(fs[f].applyAsDouble(Double.longBitsToDouble(in.get(i)))));
            }
            Files.write(dir.resolve(names[f] + ".bin"), out.array());
            System.out.println(names[f] + " " + n);
        }
        System.out.println("java " + System.getProperty("java.version") + " " + System.getProperty("os.arch"));
    }

}
