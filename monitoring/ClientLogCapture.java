import java.awt.Color;
import java.awt.Font;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import javax.imageio.ImageIO;

/** Render verbatim excerpts of the client's successful response without desktop access. */
class ClientLogCapture {
    public static void main(String[] args) throws Exception {
        Path log = Path.of(args[0]);
        String stage = null;
        List<String> rows = new ArrayList<>();
        int remaining = 0;
        boolean skipped = false;
        try (var reader = Files.newBufferedReader(log)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.matches("--- [a-z-]+\\.log ---")) {
                    stage = line.split(" ")[1];
                    continue;
                }
                if (stage == null) continue;
                if (line.equals("Metrics API HTTP 200")) remaining = 10;
                if (rows.isEmpty() && remaining == 0) continue;
                if (line.startsWith("  \"coreQueries\"")) remaining = 10;
                if (line.startsWith("  \"analyticsQueries\"")) remaining = 8;
                if (line.startsWith("  \"queryLatencyMs\"")) remaining = 13;
                if (remaining > 0) {
                    if (skipped) rows.add("    ...");
                    rows.add(line);
                    remaining--;
                    skipped = false;
                } else {
                    skipped = true;
                }
                if (line.equals("}")) {
                    if (skipped) {
                        rows.add("    ...");
                        rows.add("}");
                    }
                    render(log, stage, rows);
                    return;
                }
            }
        }
        throw new IllegalStateException("No complete Metrics API response in client.log");
    }

    private static void render(Path log, String stage, List<String> rows) throws Exception {
        String title = log.getParent().getFileName() + "   /   client.log   /   " + stage + "   /   excerpt";
        int columns = Math.max(title.length(), rows.stream().mapToInt(String::length).max().orElse(0));
        BufferedImage image = new BufferedImage(64 + 13 * columns, 104 + 28 * rows.size(), BufferedImage.TYPE_INT_RGB);
        Graphics2D g = image.createGraphics();
        g.setRenderingHint(RenderingHints.KEY_TEXT_ANTIALIASING, RenderingHints.VALUE_TEXT_ANTIALIAS_ON);
        g.setColor(new Color(0x101C2D));
        g.fillRect(0, 0, image.getWidth(), image.getHeight());
        g.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 20));
        g.setColor(new Color(0x89BDF8));
        g.drawString(title, 32, 40);
        int y = 84;
        for (String row : rows) {
            g.setColor(new Color(row.startsWith("  \"") || row.startsWith("Metrics") ? 0x72E3C2 : 0xEDF2FA));
            g.drawString(row, 32, y);
            y += 28;
        }
        g.dispose();
        ImageIO.write(image, "png", log.resolveSibling("metrics-client.png").toFile());
    }
}
