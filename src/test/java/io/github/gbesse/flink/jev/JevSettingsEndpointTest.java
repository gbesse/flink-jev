package io.github.gbesse.flink.jev;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JevSettingsEndpointTest {
  private void check(String endpoint) {
    new JevSettings(endpoint, "fixture", "fixture", 0.8, 4096, 1000, 1).validate();
  }

  @Test void rejectsHostlessUrisWithoutNullPointer() {
    assertThrows(IllegalArgumentException.class, () -> check("http:/relative"));
    assertThrows(IllegalArgumentException.class, () -> check("https:/relative"));
    assertDoesNotThrow(() -> check("https://example.org/decision"));
    assertDoesNotThrow(() -> check("http://localhost:9000/decision"));
  }
}
