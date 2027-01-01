package io.masar.order.ops;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

/**
 * The operations page.
 *
 * <p>Server rendered on purpose: it has to work when JavaScript is the thing that is broken, and it
 * is read by people who are already having a bad day. The only action it offers is replaying a dead
 * letter, and that is a plain form post.</p>
 */
@Controller
public class OpsPageController {

    private final OpsViewService opsViewService;

    public OpsPageController(OpsViewService opsViewService) {
        this.opsViewService = opsViewService;
    }

    @GetMapping("/")
    public String home() {
        return "redirect:/ops";
    }

    @GetMapping("/ops")
    public String ops(Model model) {
        model.addAttribute("view", opsViewService.build());
        return "ops";
    }

    @PostMapping("/ops/dead-letters/{id}/replay")
    public String replay(@PathVariable long id, RedirectAttributes redirectAttributes) {
        try {
            opsViewService.replay(id);
            redirectAttributes.addFlashAttribute("notice", "Dead letter " + id + " was put back on its topic.");
        } catch (RuntimeException e) {
            redirectAttributes.addFlashAttribute("error",
                    "Dead letter " + id + " could not be replayed: " + e.getMessage());
        }
        return "redirect:/ops";
    }
}
