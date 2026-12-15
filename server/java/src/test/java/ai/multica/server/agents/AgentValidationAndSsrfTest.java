package ai.multica.server.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.agents.AgentValidation.ResolvedPermission;
import ai.multica.server.agents.AgentValidation.StarterInput;
import ai.multica.server.agents.AgentValidation.TargetDto;
import ai.multica.server.agents.AgentValidation.TargetSpec;
import ai.multica.server.agents.AgentValidation.ValidationException;
import ai.multica.server.agents.SkillBundleParser.ArchiveParseException;
import ai.multica.server.agents.SkillBundleParser.Frontmatter;
import ai.multica.server.agents.SkillBundleParser.ImportedSkill;
import ai.multica.server.agents.SsrfSafeHttpFetcher.FetchedResponse;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportCapExceededException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.SsrfBlockedException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;

class AgentValidationAndSsrfTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void ssrfValidationRejectsAllLoopbackPrivateLinkLocalMulticastAndMappedIps() throws Exception {
        List<String> blockedIps = List.of(
                "0.0.0.0",
                "0.1.2.3",
                "127.0.0.1",
                "127.255.255.254",
                "10.0.0.1",
                "10.255.255.255",
                "100.64.0.1",
                "100.127.255.254",
                "169.254.169.254",
                "172.16.0.1",
                "172.31.255.254",
                "192.0.0.1",
                "192.0.2.1",
                "192.168.0.1",
                "198.18.0.1",
                "198.51.100.1",
                "203.0.113.1",
                "224.0.0.1",
                "240.0.0.1",
                "255.255.255.255",
                "::",
                "::1",
                "fe80::1",
                "fc00::1",
                "fd12:3456:789a::1",
                "ff02::1",
                "2001:db8::1",
                "64:ff9b::10.0.0.1",
                "64:ff9b::127.0.0.1");

        for (String ip : blockedIps) {
            InetAddress addr = InetAddress.getByName(ip);
            assertThat(SsrfSafeHttpFetcher.isPublicIpAddress(addr))
                    .as("expected blocked IP: " + ip)
                    .isFalse();
        }

        // Test raw IPv4-mapped IPv6 bytes explicitly because InetAddress.getByName("::ffff:127.0.0.1")
        // collapses to Inet4Address in the JDK, whereas a crafted 16-byte Inet6Address could otherwise slip past.
        InetAddress mappedLoopback = InetAddress.getByAddress(
                "mapped",
                new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xff, (byte) 0xff, 127, 0, 0, 1});
        assertThat(SsrfSafeHttpFetcher.isPublicIpAddress(mappedLoopback)).isFalse();

        for (String publicIp : List.of("1.1.1.1", "8.8.8.8", "93.184.216.34", "2606:4700:4700::1111")) {
            assertThat(SsrfSafeHttpFetcher.isPublicIpAddress(InetAddress.getByName(publicIp)))
                    .as("expected public IP: " + publicIp)
                    .isTrue();
        }

        SsrfSafeHttpFetcher.DnsResolver publicDns =
                host -> new InetAddress[]{InetAddress.getByName("93.184.216.34")};
        for (String badUri : List.of(
                "http://skills.example.com/SKILL.md",
                "https://user:pass@skills.example.com/SKILL.md",
                "https://localhost/SKILL.md",
                "https://sub.localhost/SKILL.md",
                "https://metadata.internal/SKILL.md",
                "https://printer.local/SKILL.md")) {
            assertThatThrownBy(() -> SsrfSafeHttpFetcher.validatePublicHttpsUri(URI.create(badUri), publicDns))
                    .as(badUri)
                    .isInstanceOf(SsrfBlockedException.class);
        }
    }

    @Test
    void ssrfFetcherBlocksOpenRedirectsToPrivateIpsAndStripsAuthAcrossHosts() throws Exception {
        SsrfSafeHttpFetcher.DnsResolver dns = host -> switch (host) {
            case "skills.example.com", "cdn.example.net" ->
                    new InetAddress[]{InetAddress.getByName("93.184.216.34")};
            case "evil-rebind.example.com" ->
                    new InetAddress[]{InetAddress.getByName("169.254.169.254")};
            default -> new InetAddress[]{InetAddress.getByName(host)};
        };

        AtomicReference<Map<String, String>> cdnHeaders = new AtomicReference<>();
        SsrfSafeHttpFetcher fetcher = new SsrfSafeHttpFetcher(dns, (uri, headers, timeout, maxBytes) -> {
            if ("/to-loopback".equals(uri.getPath())) {
                return new FetchedResponse(302, Map.of("Location", "https://127.0.0.1/secret"), new byte[0]);
            }
            if ("/to-imds-dns".equals(uri.getPath())) {
                return new FetchedResponse(302, Map.of("Location", "https://evil-rebind.example.com/meta"), new byte[0]);
            }
            if ("/to-http".equals(uri.getPath())) {
                return new FetchedResponse(301, Map.of("Location", "http://cdn.example.net/SKILL.md"), new byte[0]);
            }
            if ("/to-cdn".equals(uri.getPath())) {
                return new FetchedResponse(302, Map.of("Location", "https://cdn.example.net/SKILL.md"), new byte[0]);
            }
            if ("cdn.example.net".equals(uri.getHost())) {
                cdnHeaders.set(headers);
                return new FetchedResponse(200, Map.of(), "# Skill".getBytes(StandardCharsets.UTF_8));
            }
            throw new IOException("unexpected request: " + uri);
        });

        Instant deadline = Instant.now().plusSeconds(30);
        for (String path : List.of("/to-loopback", "/to-imds-dns", "/to-http")) {
            assertThatThrownBy(() -> fetcher.get(
                    URI.create("https://skills.example.com" + path), Map.of(), 1024, deadline))
                    .isInstanceOf(SsrfBlockedException.class);
        }

        FetchedResponse ok = fetcher.get(
                URI.create("https://skills.example.com/to-cdn"),
                Map.of("Authorization", "Bearer secret-token", "Accept", "text/plain"),
                1024,
                deadline);
        assertThat(ok.statusCode()).isEqualTo(200);
        assertThat(new String(ok.body(), StandardCharsets.UTF_8)).isEqualTo("# Skill");
        assertThat(cdnHeaders.get()).doesNotContainKey("Authorization").containsEntry("Accept", "text/plain");
    }

    @Test
    void archiveParserHandlesWrapperDirsFrontmatterNoiseAndRejectsCollisionsAndInvalidZips() throws Exception {
        Map<String, String> entries = new LinkedHashMap<>();
        entries.put("my-skill/SKILL.md", """
                ---
                name: Archive Skill
                description: |
                  Multi-line summary trimmed cleanly
                ---
                # Body
                """);
        entries.put("my-skill/scripts/run.py", "print('ok')\n");
        entries.put("my-skill/assets/logo.png", "binary-ignored");
        entries.put("my-skill/.DS_Store", "ignored");
        entries.put("my-skill/LICENSE.txt", "MIT");
        entries.put("__MACOSX/my-skill/._SKILL.md", "ignored");

        byte[] zip = buildZip(entries);
        ImportedSkill parsed = SkillBundleParser.parseArchive(zip, "uploaded.skill");
        assertThat(parsed.name()).isEqualTo("Archive Skill");
        assertThat(parsed.description()).isEqualTo("Multi-line summary trimmed cleanly");
        assertThat(parsed.content()).contains("# Body");
        assertThat(parsed.files()).containsExactly(
                new SkillBundleParser.SupportingFile("scripts/run.py", "print('ok')\n"));

        Frontmatter fm = SkillBundleParser.parseFrontmatter("---\nname: 42\ndescription: true\n---\nbody");
        assertThat(fm.name()).isEqualTo("42");
        assertThat(fm.description()).isEqualTo("true");

        assertThatThrownBy(() -> SkillBundleParser.parseArchive("not-a-zip".getBytes(StandardCharsets.UTF_8), "a.zip"))
                .isInstanceOf(ArchiveParseException.class)
                .hasMessageContaining("not a valid .skill/.zip archive");

        Map<String, String> collision = new LinkedHashMap<>();
        collision.put("SKILL.md", "# Root");
        collision.put("docs/guide.md", "one");
        collision.put("docs/./guide.md", "two");
        assertThatThrownBy(() -> SkillBundleParser.parseArchive(buildZip(collision), "dup.zip"))
                .isInstanceOf(ArchiveParseException.class)
                .hasMessageContaining("resolve to the same path");

        Map<String, String> tooManyFiles = new LinkedHashMap<>();
        tooManyFiles.put("SKILL.md", "---\nname: Many\n---\n# Many");
        for (int i = 0; i < 513; i++) {
            tooManyFiles.put("refs/f" + i + ".md", "x");
        }
        assertThatThrownBy(() -> SkillBundleParser.parseArchive(buildZip(tooManyFiles), "many.zip"))
                .isInstanceOf(ImportCapExceededException.class)
                .hasMessageContaining("512 file limit");
    }

    @Test
    void agentValidationCoversBlockedArgsThinkingQoderGatewayMaskAndPermissions() throws Exception {
        assertThatThrownBy(() -> AgentValidation.validateCustomArgs("claude", List.of("--effort=high")))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("\"--effort\" is managed by Multica for runtime \"claude\"");
        assertThatThrownBy(() -> AgentValidation.validateCustomArgs("omp", List.of("--session", "abc")))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("\"--session\" is managed by Multica for runtime \"omp\"");
        assertThatThrownBy(() -> AgentValidation.validateCustomArgs("omp", List.of("--thinking=high")))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("\"--thinking\" is managed by Multica for runtime \"omp\"");
        AgentValidation.validateCustomArgs("codex", List.of("--model", "gpt-5.4"));

        assertThat(AgentValidation.thinkingLevelRejectedWithoutModel("omp")).isTrue();
        assertThat(AgentValidation.thinkingLevelRejectedWithoutModel("codex")).isFalse();
        assertThat(AgentValidation.isKnownServiceTier("codex", "fast")).isTrue();
        assertThat(AgentValidation.isKnownServiceTier("claude", "fast")).isFalse();
        assertThat(AgentValidation.modelKnownIncompatibleWithProvider("codex", "claude-sonnet-4-6")).isTrue();
        assertThat(AgentValidation.modelKnownIncompatibleWithProvider("claude", "gpt-5.4")).isTrue();
        assertThat(AgentValidation.modelKnownIncompatibleWithProvider("codex", "custom-local-llm")).isFalse();

        String preserved = AgentValidation.preserveMaskedGatewayToken(
                json,
                json.readTree("{\"gateway\":{\"url\":\"https://gw.test\",\"token\":\"***\"}}"),
                "{\"gateway\":{\"token\":\"real-secret-token\"}}");
        assertThat(json.readTree(preserved).requiredAt("/gateway/token").asText()).isEqualTo("real-secret-token");

        assertThatThrownBy(() -> AgentValidation.validateQoderAgentConfig(json.readTree("{}")))
                .isInstanceOf(ValidationException.class);
        AgentValidation.validateQoderAgentConfig(json.readTree(
                "{\"qoder_agent_id\":\"agent_abc123\",\"repository\":{\"url\":\"https://github.com/acme/app\",\"ref\":\"main\"}}"));

        List<StarterInput> tooManyStarters = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            tooManyStarters.add(new StarterInput("L" + i, "P" + i));
        }
        assertThatThrownBy(() -> AgentValidation.validateConversationStarters(tooManyStarters))
                .isInstanceOf(ValidationException.class);

        UUID wsId = UUID.randomUUID();
        UUID memberA = UUID.randomUUID();
        UUID memberB = UUID.randomUUID();
        ResolvedPermission memberList = AgentValidation.parsePermissionInput(
                        wsId, "public_to", List.of(new TargetDto("member", memberA.toString())), true, true, null)
                .orElseThrow();
        assertThat(memberList.legacyVisibility()).isEqualTo("private");
        assertThat(AgentValidation.agentInvocationMembersAdds("private", List.of(), memberList)).isTrue();
        assertThat(AgentValidation.agentInvocationMembersAdds(
                "public_to", List.of(new TargetSpec("member", memberA)), memberList)).isFalse();
        ResolvedPermission expanded = AgentValidation.parsePermissionInput(
                        wsId,
                        "public_to",
                        List.of(new TargetDto("member", memberA.toString()), new TargetDto("member", memberB.toString())),
                        true,
                        true,
                        null)
                .orElseThrow();
        assertThat(AgentValidation.agentInvocationMembersAdds(
                "public_to", List.of(new TargetSpec("member", memberA)), expanded)).isTrue();
    }

    static byte[] buildZip(Map<String, String> files) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zos = new ZipOutputStream(out, StandardCharsets.UTF_8)) {
            for (var entry : files.entrySet()) {
                zos.putNextEntry(new ZipEntry(entry.getKey()));
                zos.write(entry.getValue().getBytes(StandardCharsets.UTF_8));
                zos.closeEntry();
            }
        }
        return out.toByteArray();
    }
}
