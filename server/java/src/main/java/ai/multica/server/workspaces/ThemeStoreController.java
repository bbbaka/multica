package ai.multica.server.workspaces;

import ai.multica.server.auth.TaskPermission;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller for community theme store listing, zip download, and screenshot proxying
 * (Routes 25–27).
 */
@RestController
@RequestMapping("/api/theme-store/themes")
class ThemeStoreController {
    private final ThemeStoreService themeStore;

    ThemeStoreController(ThemeStoreService themeStore) {
        this.themeStore = themeStore;
    }

    // Route 25: GET /api/theme-store/themes
    @TaskPermission
    @GetMapping({"", "/"})
    ResponseEntity<?> listThemes() {
        return ResponseEntity.ok(themeStore.listThemes());
    }

    // Route 26: GET /api/theme-store/themes/{themeId}/package
    @TaskPermission
    @GetMapping({"/{themeId}/package", "/{themeId}/package/"})
    ResponseEntity<byte[]> getThemePackage(@PathVariable String themeId) {
        return themeStore.getThemePackage(themeId);
    }

    // Route 27: GET /api/theme-store/themes/{themeId}/screenshots/{mode}
    @TaskPermission
    @GetMapping({"/{themeId}/screenshots/{mode}", "/{themeId}/screenshots/{mode}/"})
    ResponseEntity<byte[]> getThemeScreenshot(@PathVariable String themeId, @PathVariable String mode) {
        return themeStore.getThemeScreenshot(themeId, mode);
    }

    @ExceptionHandler(HttpFailure.class)
    ResponseEntity<?> handleHttpFailure(HttpFailure failure) {
        return failure.response();
    }
}
