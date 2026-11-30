package tpf;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

final class Fs {
    private Fs() {}

    static boolean sincronizarPasta(Path pasta) {
        try (FileChannel dir = FileChannel.open(pasta, StandardOpenOption.READ)) {
            dir.force(true);
            return true;
        } catch (IOException | UnsupportedOperationException | SecurityException e) {
            System.err.println("AVISO: não foi possível sincronizar a entrada de diretório de "
                    + pasta.toAbsolutePath() + " (" + e.getMessage() + ")."
                    + " A durabilidade da alteração depende do sistema de ficheiros.");
            return false;
        }
    }
}
