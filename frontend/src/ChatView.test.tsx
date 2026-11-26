// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Composer, composerAction } from "./ChatView";

afterEach(cleanup);

describe("composerAction", () => {
  it.each([
    [false, "", "send"],
    [false, "hello", "send"],
    [true, "", "stop"],
    [true, "   \n", "stop"], // 空白のみは送信できない入力なので停止のまま
    [true, "a", "send"],
  ] as const)("running=%s text=%j → %s", (running, text, expected) => {
    expect(composerAction(running, text)).toBe(expected);
  });
});

function setup(running: boolean) {
  const onSend = vi.fn<(content: string) => Promise<void>>().mockResolvedValue(undefined);
  const onStop = vi.fn<() => Promise<void>>().mockResolvedValue(undefined);
  const utils = render(<Composer sessionId="s1" running={running} onSend={onSend} onStop={onStop} />);
  const textarea = screen.getByRole("textbox");
  const rerender = (next: boolean) =>
    utils.rerender(<Composer sessionId="s1" running={next} onSend={onSend} onStop={onStop} />);
  return { onSend, onStop, textarea, rerender };
}

describe("Composer", () => {
  it("待機中は送信ボタンのみで、入力を送信できる", async () => {
    const { onSend, textarea } = setup(false);
    expect(screen.queryByRole("button", { name: "停止" })).toBeNull();
    expect((screen.getByRole("button", { name: "送信" }) as HTMLButtonElement).disabled).toBe(true);

    fireEvent.change(textarea, { target: { value: "hi" } });
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "送信" })));
    expect(onSend).toHaveBeenCalledWith("hi", null);
  });

  it("応答中は入力の有無で停止⇔送信が切り替わる", () => {
    const { textarea } = setup(true);
    expect(screen.getByRole("button", { name: "停止" })).toBeTruthy();

    fireEvent.change(textarea, { target: { value: "x" } });
    expect(screen.queryByRole("button", { name: "停止" })).toBeNull();
    expect((screen.getByRole("button", { name: "送信" }) as HTMLButtonElement).disabled).toBe(false);

    fireEvent.change(textarea, { target: { value: "" } });
    expect(screen.getByRole("button", { name: "停止" })).toBeTruthy();
  });

  it("応答中に入力すると追加の指示として送信できる", async () => {
    const { onSend, onStop, textarea } = setup(true);
    fireEvent.change(textarea, { target: { value: "もっと短く" } });
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "送信" })));
    expect(onSend).toHaveBeenCalledWith("もっと短く", null);
    expect(onStop).not.toHaveBeenCalled();
    // 送信後は入力が空に戻るので停止ボタンになる
    expect(screen.getByRole("button", { name: "停止" })).toBeTruthy();
  });

  it("停止を押すとキャンセルを要求し、run が終わるまで二重押しできない", async () => {
    const { onStop, rerender } = setup(true);
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "停止" })));
    expect(onStop).toHaveBeenCalledTimes(1);
    const stopButton = screen.getByRole("button", { name: "停止" }) as HTMLButtonElement;
    expect(stopButton.disabled).toBe(true);

    // run 終了（messageCancelled）で待機状態へ戻る
    rerender(false);
    expect(screen.queryByRole("button", { name: "停止" })).toBeNull();
    expect(screen.getByRole("button", { name: "送信" })).toBeTruthy();
  });

  it("キャンセル要求が失敗したらエラーを出し、停止ボタンを再度押せる", async () => {
    const { onStop } = setup(true);
    onStop.mockRejectedValueOnce(new Error("502 Bad Gateway"));
    await act(async () => fireEvent.click(screen.getByRole("button", { name: "停止" })));
    expect(screen.getByText(/停止できませんでした/)).toBeTruthy();
    expect((screen.getByRole("button", { name: "停止" }) as HTMLButtonElement).disabled).toBe(false);
  });

  it("応答中に空のまま Enter を押しても停止しない", () => {
    const { onStop, onSend, textarea } = setup(true);
    fireEvent.keyDown(textarea, { key: "Enter" });
    expect(onStop).not.toHaveBeenCalled();
    expect(onSend).not.toHaveBeenCalled();
  });
});
